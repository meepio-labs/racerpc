'use strict';

// Unary + streaming RPC 服务端，与 Java native / Go / Python server 互通。

const net = require('node:net');
const tls = require('node:tls');
const os = require('node:os');

const { Frame, encode, decode, FRAME_REQUEST, FRAME_RESPONSE,
  FRAME_HEARTBEAT_PING, FRAME_HEARTBEAT_PONG,
  FRAME_STREAM_OPEN, FRAME_STREAM_DATA, FRAME_STREAM_CLOSE, FRAME_STREAM_RST,
  SERIALIZE_PROTOBUF, SERIALIZE_HESSIAN2, SERIALIZE_JSON,
  COMPRESS_NONE, COMPRESS_GZIP, DEFAULT_COMPRESS_MIN_BYTES,
  MAX_BODY_LENGTH, ShortReadError, MagicMismatchError,
  UnsupportedHeaderError, FrameTooLargeError } = require('../frame/frame.js');
const wire = require('../wire/wire.js');
const metrics = require('../metrics/metrics.js');
const { defaultRegisterOptions } = require('../registry/registry.js');
const callCtx = require('../context/context.js');
const tracing = require('../tracing.js');
const { defaultLogger } = require('../logging/logging.js');

function _peerAddr(sock) {
  try { return sock.remoteAddress + ':' + sock.remotePort; }
  catch (_) { return null; }
}

const SERIALIZE_TYPE_NAMES = {
  [SERIALIZE_PROTOBUF]: 'PROTOBUF',
  [SERIALIZE_HESSIAN2]: 'HESSIAN2',
  [SERIALIZE_JSON]: 'JSON',
};

function _serializeTypeName(code) {
  return SERIALIZE_TYPE_NAMES[code] || ('UNKNOWN(' + code + ')');
}

class StreamWriteError extends Error {
  constructor(message) {
    super(message);
    this.name = 'StreamWriteError';
    this.code = 'NETWORK';
  }
}

class StreamBufferFullError extends Error {
  constructor(limit) {
    super('stream send buffer full (' + limit + ' bytes)');
    this.name = 'StreamBufferFullError';
    this.code = 'LIMIT';
    this.limit = limit;
  }
}

// 把业务异常还原成线路错误码。框架内部拒绝路径沿用 "CODE: message" 文案，
// 这里提取前缀作为 errorCode，error 仍保留完整文案。
function _resetCodeAndMessage(err) {
  let message;
  if (err instanceof Error) message = err.message || err.name;
  else message = String(err);
  if (!message) message = 'stream failed';
  const match = /^([A-Z][A-Z0-9_]{0,31}):\s?([\s\S]*)$/.exec(message);
  if (match) return { code: match[1], message };
  if (err instanceof FrameTooLargeError) return { code: 'SERIALIZE', message };
  if (err && typeof err.code === 'string' && /^[A-Z][A-Z0-9_]{0,31}$/.test(err.code)) {
    return { code: err.code, message };
  }
  return { code: 'UNKNOWN', message };
}

// Provider 默认值与 Java/Go/Python 对齐：限制在途工作，并为慢 handler 设置
// 与客户端默认调用超时一致的 10s 上限。
const DEFAULT_MAX_INFLIGHT = 1024;
const DEFAULT_HANDLER_TIMEOUT_MS = 10000;
// 每条双向流入站队列默认上限，与 Java BidiStream / Go / Python 的 64 条对齐。
const DEFAULT_BIDI_RECV_QUEUE = 64;
// 每条双向流入站队列的累计字节上限，与 Java / Go / Python 的 32 MiB 对齐。
// 单帧正文上限 10 MiB，只限条数时一条不消费的流最多可缓存约 640 MiB。
const DEFAULT_BIDI_RECV_BUFFER_BYTES = 32 * 1024 * 1024;
// 单条流允许在 socket 里排队的字节数。超过后 send() 立即失败并回 RST，
// 防止忽略 write() 背压的生产者把进程内存堆满；0 表示不限制。
const DEFAULT_MAX_STREAM_BUFFERED_BYTES = 32 * 1024 * 1024;
// STREAM_RST 附件超限时替换后的固定错误串，与 Java / Go / Python 一致。
const RST_MESSAGE_TOO_LONG = 'error message exceeds RACE attachment limit';

function _normalizeCompression(value) {
  if (value === undefined || value === null || value === 'none' || value === COMPRESS_NONE) {
    return COMPRESS_NONE;
  }
  if (value === 'gzip' || value === COMPRESS_GZIP) return COMPRESS_GZIP;
  throw new RangeError('unsupported rpc compression: ' + value + ' (supported: none, gzip)');
}

class Server {
  constructor(opts) {
    opts = opts || {};
    // Native listener TLS options (cert, key, ca, requestCert, rejectUnauthorized).
    this._tlsOptions = opts.tls || null;
    // 出站正文压缩。attachments 始终明文；GZIP 只作用于 body。
    this._compress = _normalizeCompression(opts.compress);
    this._compressMinBytes = opts.compressMinBytes ?? DEFAULT_COMPRESS_MIN_BYTES;
    if (!Number.isInteger(this._compressMinBytes)) {
      throw new RangeError('invalid compressMinBytes');
    }
    this._handlers = new Map();          // serviceKey#methodName -> unary handler
    this._streamHandlers = new Map();    // serviceKey#methodName -> server-streaming handler
    this._bidiHandlers = new Map();      // serviceKey#methodName -> {newMsg, handle}
    this._rateLimiter = null;
    this._rateLimitKeyResolver = null;
    // 调用方认证与授权（默认关闭）。
    this._authenticator = null;
    this._accessPolicy = null;
    // 未配置认证时的启动兜底：requireAuth 打开时 start() 失败，默认只打告警。
    this._requireAuth = opts.requireAuth === true;
    this._warnOnDisabledAuth = opts.warnOnDisabledAuth !== false;
    this._ln = null;
    this._actualAddr = null;
    // 默认 WARN 级别写 stderr，setLogger(fn) 可注入 fn(level, msg, fields)。
    this._log = defaultLogger;
    // 链路追踪钩子：{ startSpan(name, traceId, spanId) -> { end(err) } }，null 表示不采集。
    this._tracer = null;
    // 背压与优雅停机
    this._maxInflight = DEFAULT_MAX_INFLIGHT; // <=0 表示不限
    this._inflight = 0;
    // 服务/方法级并发上限（对齐 Java setServiceMaxInflight/setMethodMaxInflight）
    this._serviceLimits = new Map();
    this._methodLimits = new Map();
    this._serviceInflight = new Map();
    this._methodInflight = new Map();
    this._handlerTimeoutMs = DEFAULT_HANDLER_TIMEOUT_MS; // <=0 表示不限
    // 单条流在 socket 中排队的字节上限，<=0 表示不限。
    this._maxStreamBufferedBytes = DEFAULT_MAX_STREAM_BUFFERED_BYTES;
    // 每条双向流入站队列的消息条数上限，必须为正整数。
    this._bidiRecvQueue = DEFAULT_BIDI_RECV_QUEUE;
    // 每条双向流入站队列的累计字节上限，必须为正整数。
    this._bidiRecvBufferBytes = DEFAULT_BIDI_RECV_BUFFER_BYTES;
    this._draining = false;
    this._drainWaiters = [];             // inflight 归零时的等待回调
    this._stopped = false;
    this._conns = new Set();             // 活跃 client 连接
    this._maxConnections = 10000;        // 入站连接上限，<=0 不限
    this._admitted = new Set();          // 已占位的原始连接（含 TLS 握手中的连接）
    // 可选服务注册：publish 绑定注册中心与实例，start 成功后注册，停机时先摘流再注销。
    this._registry = null;
    this._instance = null;
    this._published = false;
    this._shutdownPromise = null;
  }

  register(serviceKey, methodName, handler) {
    this._handlers.set(serviceKey + '#' + methodName, handler);
  }

  _encode(frame) {
    return encode(frame, this._compress, this._compressMinBytes);
  }

  // server-streaming: handler(paramTypes, paramBytes, sender[, ctx]) -> Promise
  // 正常返回后框架自动发送 STREAM_CLOSE；handler 也可以提前 sender.close()。
  registerStream(serviceKey, methodName, handler) {
    this._streamHandlers.set(serviceKey + '#' + methodName, handler);
  }

  // bidi/client-streaming: opts = { newMsg: () => Type, handle: async (recv, sender) => {} }
  registerBidiStream(serviceKey, methodName, opts) {
    this._bidiHandlers.set(serviceKey + '#' + methodName, opts);
  }

  /**
   * Provider 限流准入。fn(key) 返回 false 时 REQUEST/STREAM_OPEN 收到 LIMIT。
   * keyResolver(serviceKey, methodName) 可返回方法级或其他维度的限流键；
   * 省略、非函数或返回空值时沿用 serviceKey。每次判定会记录 allow/limit 指标。
   */
  setRateLimiter(fn, keyResolver) {
    this._rateLimiter = fn;
    this._rateLimitKeyResolver = typeof keyResolver === 'function' ? keyResolver : null;
  }

  _admitRateLimit(parsed) {
    if (!this._rateLimiter) return true;
    let key = parsed.serviceKey;
    if (this._rateLimitKeyResolver) {
      key = this._rateLimitKeyResolver(parsed.serviceKey, parsed.methodName) || parsed.serviceKey;
    }
    const allowed = this._rateLimiter(key);
    metrics.ratelimitDecision(parsed.serviceKey, allowed ? 'allow' : 'limit');
    return allowed;
  }

  /**
   * 启用调用方认证。fn(req) 返回可信 principal，返回空值或抛错即拒绝（UNAUTHORIZED）。
   * req = { serviceKey, methodName, protocol, caller, token, metadata }，
   * token/caller 在认证通过前只是调用方声明。传 null 关闭认证（默认）。
   * 实现应为同步且快速；需要远程校验时请在实现内部缓存结果。
   */
  setAuthenticator(fn) { this._authenticator = typeof fn === 'function' ? fn : null; }

  /** 认证通过后的服务/方法级授权策略 fn(principal, req) => boolean；null 表示全部放行。 */
  setAccessPolicy(fn) { this._accessPolicy = typeof fn === 'function' ? fn : null; }

  isAuthenticationEnabled() { return this._authenticator !== null; }

  /** 要求 start() 前必须配置 authenticator；未配置时启动失败而不是静默放行。 */
  setRequireAuth(require) { this._requireAuth = require === true; }

  /** 未配置认证时是否在启动阶段打告警，默认开启。 */
  setWarnOnDisabledAuth(warn) { this._warnOnDisabledAuth = warn !== false; }

  // 返回非 null 表示必须拒绝启动；没有认证但允许启动时留一条告警。
  _checkAuthenticationOnStart(addr) {
    if (this._authenticator) return null;
    if (this._requireAuth) {
      return new Error('authentication is required but no authenticator is configured;'
        + ' call setAuthenticator or turn requireAuth off');
    }
    if (this._warnOnDisabledAuth) {
      this._log('warn', 'rpc server starts without authentication', {
        addr,
        hint: 'call setAuthenticator or enable requireAuth to enforce it',
      });
    }
    return null;
  }

  /**
   * 由入站帧构造 handler 可见的调用上下文。认证通过时 caller 用可信 principal
   * 覆盖，避免 handler 读到调用方自报的身份。
   */
  _callContext(f, parsed, principal) {
    const ctx = callCtx.CallContext.fromAttachments(f.attachments);
    if (principal) ctx.caller = principal;
    ctx.serviceKey = parsed.serviceKey;
    ctx.methodName = parsed.methodName;
    return ctx;
  }

  // 返回 { principal } 或 { code, message }；认证器抛错收敛为 UNAUTHORIZED。
  _authorize(f, parsed) {
    const authenticate = this._authenticator;
    if (!authenticate) return { principal: '' };
    const metadata = f.attachments || {};
    const req = {
      serviceKey: parsed.serviceKey,
      methodName: parsed.methodName,
      protocol: 'native',
      caller: metadata.caller || '',
      token: metadata.authToken || '',
      metadata,
    };
    let principal;
    try {
      principal = authenticate(req);
    } catch (e) {
      return { code: 'UNAUTHORIZED', message: String(e && e.message || e) };
    }
    if (!principal) return { code: 'UNAUTHORIZED', message: 'authentication rejected' };
    const policy = this._accessPolicy;
    if (policy) {
      let allowed;
      try {
        allowed = policy(principal, req);
      } catch (e) {
        return { code: 'FORBIDDEN', message: String(e && e.message || e) };
      }
      if (!allowed) {
        return {
          code: 'FORBIDDEN',
          message: 'caller ' + principal + ' cannot invoke ' +
            parsed.serviceKey + '#' + parsed.methodName,
        };
      }
    }
    return { principal };
  }

  setMaxInflight(n) { this._maxInflight = n; }

  /** 设置服务级 unary 并发上限；未配置方法级上限时按服务级配额判定。 */
  setServiceMaxInflight(serviceKey, n) {
    if (!serviceKey || !String(serviceKey).trim()) {
      throw new TypeError('service limit requires a service key');
    }
    if (!Number.isInteger(n) || n <= 0) {
      throw new RangeError('service limit requires a positive max-inflight');
    }
    this._serviceLimits.set(serviceKey, n);
  }

  /** 设置单实例 unary 方法的并发上限，优先于服务级上限；同名重载共享配额。 */
  setMethodMaxInflight(serviceKey, methodName, n) {
    if (!serviceKey || !String(serviceKey).trim() || !methodName || methodName.includes('#')) {
      throw new TypeError("method limit requires a service key and a method name without '#'");
    }
    if (!Number.isInteger(n) || n <= 0) {
      throw new RangeError('method limit requires a positive max-inflight');
    }
    this._methodLimits.set(serviceKey + '#' + methodName, n);
  }

  /** 占用方法级或服务级并发额度，返回 { scope, ok, release }。 */
  _admitInflightLimits(serviceKey, methodName) {
    const key = serviceKey + '#' + methodName;
    const methodLimit = this._methodLimits.get(key);
    if (methodLimit) {
      if ((this._methodInflight.get(key) || 0) >= methodLimit) {
        return { scope: 'method', ok: false };
      }
      const next = (this._methodInflight.get(key) || 0) + 1;
      this._methodInflight.set(key, next);
      metrics.methodInflight(serviceKey, methodName, next);
      return { scope: 'method', ok: true, release: () => this._releaseInflightLimit(key, true) };
    }
    const serviceLimit = this._serviceLimits.get(serviceKey);
    if (serviceLimit) {
      if ((this._serviceInflight.get(serviceKey) || 0) >= serviceLimit) {
        return { scope: 'service', ok: false };
      }
      const next = (this._serviceInflight.get(serviceKey) || 0) + 1;
      this._serviceInflight.set(serviceKey, next);
      metrics.serviceInflight(serviceKey, next);
      return { scope: 'service', ok: true, release: () => this._releaseInflightLimit(serviceKey, false) };
    }
    return { scope: '', ok: true };
  }

  /** 归还服务/方法级额度，计数不会降到 0 以下。 */
  _releaseInflightLimit(key, method) {
    const counters = method ? this._methodInflight : this._serviceInflight;
    const remaining = Math.max(0, (counters.get(key) || 0) - 1);
    if (remaining === 0) counters.delete(key);
    else counters.set(key, remaining);
    if (method) {
      const idx = key.lastIndexOf('#');
      metrics.methodInflight(key.slice(0, idx), key.slice(idx + 1), remaining);
      return;
    }
    metrics.serviceInflight(key, remaining);
  }

  /**
   * 设置 handler 执行上限（毫秒）。超时返回 TIMEOUT，handler 仍会继续执行，
   * inflight 在原始 handler 真正结束后释放，避免慢调用绕过后端背压。
   * ms <= 0 表示关闭超时。
   */
  setHandlerTimeout(ms) {
    if (!Number.isInteger(ms) || ms > 2147483647) {
      throw new RangeError('invalid handler timeout');
    }
    this._handlerTimeoutMs = ms > 0 ? ms : 0;
  }

  setMaxConnections(n) { this._maxConnections = n; }

  /**
   * 设置单条流允许在 socket 中排队的字节上限。生产者忽略 send() 的 false 返回值时，
   * 超过上限会收到 RST（LIMIT），避免一条慢流把进程内存拖垮；0 表示不限制。
   */
  setStreamBufferedBytesLimit(n) {
    if (!Number.isInteger(n) || n < 0) {
      throw new RangeError('stream buffered bytes limit requires a non-negative integer');
    }
    this._maxStreamBufferedBytes = n;
  }

  /**
   * 设置每条双向流入站队列的消息条数上限，必须为正整数。
   * 业务不读取、队列满时该流以 LIMIT 终止，同连接上的 unary 和其他流不受影响。
   * 修改只对之后打开的流生效。
   */
  setBidiRecvQueue(n) {
    if (!Number.isInteger(n) || n < 1) {
      throw new RangeError('bidi recv queue size requires a positive integer');
    }
    this._bidiRecvQueue = n;
  }

  /**
   * 设置每条双向流入站队列的累计字节上限，必须为正整数。
   * 条数上限与字节上限同时生效，先到者拒绝：超限只以 LIMIT 结束该流，
   * 同连接上的 unary、心跳和其他流继续由读循环处理。
   * 修改只对之后打开的流生效。
   */
  setBidiRecvBufferBytes(n) {
    if (!Number.isInteger(n) || n < 1) {
      throw new RangeError('bidi recv buffer bytes requires a positive integer');
    }
    this._bidiRecvBufferBytes = n;
  }

  /** 绑定注册中心与自身实例；必须在 start 前调用。host/port 留空时由实际监听地址补齐。 */
  publish(registry, instance) {
    if (!registry || typeof registry.register !== 'function') {
      throw new TypeError('registry with register() is required');
    }
    if (!instance) throw new TypeError('instance is required');
    if (this._actualAddr) throw new Error('publish must be called before start');
    this._registry = registry;
    this._instance = instance;
    this._published = false;
  }

  // 注入结构化 logger：fn(level, msg, fields)。None 恢复默认 stderr logger。
  setLogger(fn) { this._log = typeof fn === 'function' ? fn : defaultLogger; }

  // 注入链路追踪钩子；null 关闭采集，对之后到达的请求生效。
  setTracer(tracer) { this._tracer = tracer || null; }

  /** 开启服务端 span；追踪实现异常降级为不采集，不影响请求处理。 */
  _startSpan(name, traceId, spanId) {
    if (!this._tracer) return null;
    try {
      return this._tracer.startSpan(name, traceId, spanId);
    } catch (e) {
      this._log('warn', 'tracer startSpan failed',
        { span: name, err: String(e && e.message || e) });
      return null;
    }
  }

  /** 结束 span；span.end 抛出的异常不能影响响应回写。 */
  _endSpan(span, err) {
    if (!span) return;
    try {
      span.end(err);
    } catch (e) {
      this._log('warn', 'tracer span end failed', { err: String(e && e.message || e) });
    }
  }

  /** 写 span 语义标签；实现方不提供 tag() 时静默忽略。 */
  _tagSpan(span, key, value) {
    if (!span || typeof span.tag !== 'function') return;
    try {
      span.tag(key, value);
    } catch (e) {
      this._log('warn', 'tracer span tag failed', { err: String(e && e.message || e) });
    }
  }

  /**
   * 开启 Provider 侧流式 Span，返回本次调用使用的 traceId/spanId。
   * traceId/spanId 沿用 STREAM_OPEN attachments 里的上游值，缺失时本端生成，
   * 写进 handler 上下文后由 handler 发起的下游调用继续沿用。
   */
  _startStreamSpan(f, service, method) {
    const inbound = f.attachments || {};
    const traceId = inbound[callCtx.TRACE_ID] || tracing.newTraceId();
    const spanId = inbound[callCtx.SPAN_ID] || tracing.newSpanId();
    const span = service && method ? this._startSpan(service + '#' + method, traceId, spanId) : null;
    this._tagSpan(span, 'serviceKey', service);
    this._tagSpan(span, 'method', method);
    this._tagSpan(span, 'streamRole', 'provider');
    return { span, traceId, spanId };
  }

  /**
   * 结束流式 Provider Span：先写 stream 标签与已发送数据帧数量，再按通用语义关闭。
   * 一条流一个 Span，STREAM_DATA 只计数，不逐帧上报。
   */
  _endStreamSpan(span, sender, err) {
    if (!span) return;
    let sent = 0;
    if (sender && typeof sender.dataFrames === 'function') sent = sender.dataFrames();
    this._tagSpan(span, 'stream', 'true');
    this._tagSpan(span, 'streamDataFrames', String(sent));
    this._endSpan(span, err || null);
  }

  /**
   * 准入拒绝发生在 handler 之前，单独记一个以拒绝原因收尾的短 Span。
   * service/method 未知时回退到 STREAM_OPEN attachments。
   */
  _traceStreamRejected(f, service, method, code, message) {
    const inbound = f.attachments || {};
    const svc = service || inbound.serviceKey;
    const mth = method || inbound.methodName;
    if (!svc || !mth) return;
    const { span } = this._startStreamSpan(f, svc, mth);
    this._endStreamSpan(span, null, new tracing.RejectedError(code + ': ' + message));
  }

  inflight() { return this._inflight; }

  isDraining() { return this._draining; }

  /**
   * 就绪状态快照，字段与 Java 侧 Readiness 对齐。
   * listening 表示 listener 已绑定（start 成功且未 stop），draining 表示正在
   * 优雅停机。reason 取 serving / draining / listener-not-bound，可直接作为
   * 健康检查的 detail 输出。
   */
  readiness() {
    const listening = this._ln !== null && !this._stopped;
    const draining = this._draining;
    let reason = 'serving';
    if (draining) reason = 'draining';
    else if (!listening) reason = 'listener-not-bound';
    return {
      ready: listening && !draining,
      listening,
      draining,
      addr: this._actualAddr,
      inflight: this._inflight,
      reason,
    };
  }

  /** 就绪判定：listener 已绑定且未进入摘流。供健康检查 / K8s 探针直接调用。 */
  isReady() { return this.readiness().ready; }

  _acquireInflight() {
    if (this._draining) return false;
    if (this._maxInflight <= 0) { this._inflight++; return true; }
    if (this._inflight >= this._maxInflight) return false;
    this._inflight++;
    return true;
  }

  _releaseInflight() {
    this._inflight = Math.max(0, this._inflight - 1);
    if (this._inflight === 0 && this._drainWaiters.length) {
      const ws = this._drainWaiters.splice(0);
      for (const w of ws) w();
    }
  }

  /** 优雅停机：摘流 → 注销实例 → 等 inflight 归零或超时 → 关 listener。返回是否归零。 */
  shutdown(timeoutMs = 10000) {
    if (this._shutdownPromise) return this._shutdownPromise;
    this._shutdownPromise = this._shutdown(timeoutMs);
    return this._shutdownPromise;
  }

  async _shutdown(timeoutMs) {
    this._draining = true;
    this._log('info', 'rpc shutdown: draining started',
      { addr: this._actualAddr, inflight: this._inflight });
    await this._unregisterSelf();
    const drained = await this._waitInflight(timeoutMs);
    await this.stop();
    this._log('info', 'rpc shutdown: done',
      { addr: this._actualAddr, drained, inflight: this._inflight });
    return drained;
  }

  _waitInflight(timeoutMs) {
    return new Promise((resolve) => {
      const check = () => {
        if (this._inflight === 0) { resolve(true); return; }
        if (this._drainWaiters.length === 0) {
          // 设超时兜底
          setTimeout(() => resolve(this._inflight === 0), timeoutMs);
        }
        this._drainWaiters.push(check);
      };
      check();
    });
  }

  start(addr = { host: '127.0.0.1', port: 0 }) {
    return new Promise((resolve, reject) => {
      const authGuard = this._checkAuthenticationOnStart(addr);
      if (authGuard) {
        reject(authGuard);
        return;
      }
      if (this._tlsOptions) {
        this._ln = tls.createServer(this._tlsOptions, (sock) => this._serve(sock));
        // TLS 回调在握手完成后才触发，原始连接先在这里占位，避免握手连接绕过上限。
        this._ln.on('connection', (sock) => { this._admit(sock); });
      } else {
        this._ln = net.createServer((sock) => {
          if (this._admit(sock)) this._serve(sock);
        });
      }
      this._ln.on('error', (e) => {
        this._log('error', 'rpc listen failed', { addr, err: String(e && e.message || e) });
        reject(e);
      });
      this._ln.listen(addr.port, addr.host, async () => {
        const actual = this._ln.address();
        this._actualAddr = { host: actual.address, port: actual.port };
        this._log('info', 'rpc listening', { addr: this._actualAddr });
        try {
          await this._registerSelf();
          resolve(this._actualAddr);
        } catch (e) {
          this._log('error', 'rpc registration failed',
            { addr: this._actualAddr, err: String(e && e.message || e) });
          await this._closeListener();
          reject(e);
        }
      });
    });
  }

  actualAddr() { return this._actualAddr; }

  async stop() {
    this._draining = true;
    this._stopped = true;
    await this._unregisterSelf();
    await this._closeListener();
  }

  async _registerSelf() {
    if (!this._registry) return;
    const instance = this._advertised(this._instance);
    await this._registry.register(instance, defaultRegisterOptions());
    this._instance = instance;
    this._published = true;
    this._log('info', 'rpc registered',
      { service: instance.serviceKey, addr: instance.address() });
  }

  async _unregisterSelf() {
    if (!this._registry || !this._published) return;
    const instance = this._instance;
    this._published = false;
    try {
      await this._registry.unregister(instance);
      this._log('info', 'rpc unregistered',
        { service: instance.serviceKey, addr: instance.address() });
    } catch (e) {
      this._log('warn', 'rpc unregister failed',
        { service: instance.serviceKey, addr: instance.address(), err: String(e && e.message || e) });
    }
  }

  _advertised(instance) {
    if ((!instance.host || instance.port === 0) && this._actualAddr) {
      if (!instance.host) instance.host = this._actualAddr.host;
      if (instance.port === 0) instance.port = this._actualAddr.port;
    }
    if (!instance.host || ['0.0.0.0', '::', '[::]'].includes(instance.host)) {
      instance.host = _localAdvertiseHost();
    }
    if (!instance.transportType) instance.transportType = 'native';
    return instance;
  }

  _closeListener() {
    const listener = this._ln;
    if (!listener) return Promise.resolve();
    this._ln = null;
    return new Promise((resolve) => {
      listener.close(() => resolve());
      if (typeof listener.closeAllConnections === 'function') {
        listener.closeAllConnections();
      } else {
        for (const sock of this._admitted) {
          try { sock.destroy(); } catch (_) {}
        }
      }
    });
  }

  // 强制关闭所有活跃 client 连接（测试/运维用）。
  disconnectAll() {
    for (const sock of this._admitted) {
      try { sock.destroy(); } catch (_) {}
    }
  }

  _admit(sock) {
    if (this._maxConnections > 0 && this._admitted.size >= this._maxConnections) {
      this._log('warn', 'rpc reject connection: max connections reached',
        { addr: _peerAddr(sock), max: this._maxConnections });
      try { sock.destroy(); } catch (_) {}
      return false;
    }
    this._admitted.add(sock);
    sock.on('close', () => { this._admitted.delete(sock); });
    return true;
  }

  _serve(sock) {
    this._conns.add(sock);
    sock.on('close', () => { this._conns.delete(sock); });
    let buf = Buffer.alloc(0);
    const bidiStreams = new Map(); // streamId -> recv ctx
    const streamSenders = new Map(); // streamId -> sender（server-streaming 与 bidi 共用）
    sock.on('data', (chunk) => {
      buf = buf.length === 0 ? chunk : Buffer.concat([buf, chunk]);
      while (true) {
        let result;
        try { result = decode(buf); }
        catch (e) {
          if (e instanceof ShortReadError) return;
          if (e instanceof UnsupportedHeaderError) {
            this._log('warn', 'rpc unsupported frame header, closing connection',
              { addr: _peerAddr(sock), err: String(e && e.message || e) });
          }
          sock.destroy(); return;
        }
        buf = buf.subarray(result.consumed);
        this._dispatch(sock, result.frame, bidiStreams, streamSenders);
      }
    });
    sock.on('error', (e) => {
      this._log('warn', 'rpc conn read error',
        { addr: _peerAddr(sock), err: String(e && e.message || e) });
    });
    sock.on('close', () => {
      // 业务 handler 可能正阻塞在 recv()，连接断开必须让它以 NETWORK 结束；
      // 否则协程会一直挂着，handler 超时也只会拒绝外层 Promise。
      const recvError = new Error('NETWORK: connection closed');
      for (const recv of bidiStreams.values()) {
        recv.closed = true;
        recv.error = recvError;
        while (recv.waiters.length) recv.waiters.shift()(null, recvError);
      }
      bidiStreams.clear();
      // 连接断开后 handler 可能还在推送，先取消所有流，让 send 立即失败。
      for (const sender of streamSenders.values()) sender.cancel();
      streamSenders.clear();
    });
  }

  _dispatch(sock, f, bidiStreams, streamSenders) {
    if (f.frameType === FRAME_HEARTBEAT_PING) {
      sock.write(this._encode(new Frame({ frameType: FRAME_HEARTBEAT_PONG, requestId: f.requestId })));
      return;
    }
    if (f.frameType === FRAME_REQUEST) { this._handleUnary(sock, f); return; }
    if (f.frameType === FRAME_STREAM_OPEN) {
      this._handleStreamOpen(sock, f, bidiStreams, streamSenders); return;
    }
    if (f.frameType === FRAME_STREAM_DATA) {
      this._deliverBidiData(f, bidiStreams, streamSenders); return;
    }
    if (f.frameType === FRAME_STREAM_CLOSE) { this._closeBidiRecv(f, bidiStreams); return; }
    if (f.frameType === FRAME_STREAM_RST) {
      this._cancelStream(f, bidiStreams, streamSenders); return;
    }
    // 未知帧类型或方向不对的帧：帧边界已由 decode 保证，跳过并告警，不能关掉整条连接。
    this._log('warn', 'ignoring unsupported RACE frame type', {
      addr: sock.remoteAddress, frameType: f.frameType, requestId: f.requestId,
    });
  }

  async _handleUnary(sock, f) {
    const start = Date.now();
    metrics.serverRequestStart();
    let result = 'error';
    let svc = 'unknown';
    let mth = 'unknown';
    let acquired = false;
    // 链路追踪：service/method 解析成功后开启 span，正常路径在 finally 收尾，
    // 超时路径由仍在运行的 handler 结束时收尾。
    let span = null;
    let spanError = null;
    // 序列化校验：SDK 只实现 protobuf wire，按 protobuf 解析 HESSIAN2/JSON 字节
    // 会得到与真实原因无关的解析报错，因此在解析 body 之前直接回 SERIALIZE。
    if (f.serializeType !== SERIALIZE_PROTOBUF) {
      this._log('warn', 'rpc reject: unsupported serializeType',
        { requestId: String(f.requestId), serializeType: f.serializeType });
      const body = wire.buildErrorResponse('SERIALIZE',
        'provider does not accept ' + _serializeTypeName(f.serializeType));
      const resp = new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId, body });
      try { sock.write(this._encode(resp)); } catch (_) {}
      metrics.serverRequestDone(svc, mth, result, start);
      metrics.serverRequestEnd();
      return;
    }
    // 摘流中：立即拒新请求，回 NETWORK
    if (this._draining) {
      this._log('warn', 'rpc reject: draining', { requestId: String(f.requestId) });
      const body = wire.buildErrorResponse('NETWORK', 'server draining');
      const resp = new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId, body });
      try { sock.write(this._encode(resp)); } catch (_) {}
      metrics.serverRequestDone(svc, mth, result, start);
      metrics.serverRequestEnd();
      return;
    }
    // 背压：inflight 超限回 LIMIT: server busy
    if (!this._acquireInflight()) {
      this._log('warn', 'rpc reject: inflight full',
        { requestId: String(f.requestId), inflight: this._inflight });
      const body = wire.buildErrorResponse('LIMIT', 'server busy');
      const resp = new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId, body });
      try { sock.write(this._encode(resp)); } catch (_) {}
      metrics.serverRequestDone(svc, mth, result, start);
      metrics.serverRequestEnd();
      return;
    }
    acquired = true;
    let timedOut = false;
    let inflightReleased = false;
    let releaseLimit = null; // 服务/方法级并发额度，null 表示未配置上限
    const releaseInflightOnce = () => {
      if (!acquired || inflightReleased) return;
      inflightReleased = true;
      if (releaseLimit) {
        const release = releaseLimit;
        releaseLimit = null;
        release();
      }
      this._releaseInflight();
    };
    let parsed;
    let body;
    try {
      result = 'success';
      parsed = wire.parseRequest(f.body);
      svc = parsed.serviceKey;
      mth = parsed.methodName;
      // traceId/spanId 沿用上游注入值，缺失时本端生成后写进 handler 上下文，
      // handler 里发起的下游调用据此延续同一条链路。
      const inbound = f.attachments || {};
      const traceId = inbound[callCtx.TRACE_ID] || tracing.newTraceId();
      const spanId = inbound[callCtx.SPAN_ID] || tracing.newSpanId();
      span = this._startSpan(svc + '#' + mth, traceId, spanId);
      const key = parsed.serviceKey + '#' + parsed.methodName;
      const auth = this._authorize(f, parsed);
      // 服务/方法级并发隔离：慢了只耗尽自己的配额，不挤占同进程其他方法。
      const slot = auth.code
        ? { ok: true, scope: '' }
        : this._admitInflightLimits(parsed.serviceKey, parsed.methodName);
      if (slot.release) releaseLimit = slot.release;
      if (auth.code) {
        result = 'error';
        this._log('warn', 'rpc auth rejected', {
          requestId: String(f.requestId), service: parsed.serviceKey,
          method: parsed.methodName, code: auth.code,
        });
        body = wire.buildErrorResponse(auth.code, auth.message);
      } else if (!slot.ok) {
        result = 'error';
        this._log('warn', 'rpc reject: inflight limit full', {
          requestId: String(f.requestId), service: parsed.serviceKey,
          method: parsed.methodName, scope: slot.scope,
        });
        body = wire.buildErrorResponse('LIMIT', 'server busy');
      } else if (!this._admitRateLimit(parsed)) {
        result = 'error';
        body = wire.buildErrorResponse('LIMIT', 'rate limit exceeded for ' + parsed.serviceKey);
      } else {
        const h = this._handlers.get(key);
        if (!h) {
          result = 'error';
          body = wire.buildErrorResponse('BAD_REQUEST',
            'no method ' + parsed.methodName + ' on ' + parsed.serviceKey);
        } else {
          try {
            // 第三个参数是本次调用的 CallContext；既有 handler 不声明它，行为不变。
            // 同时绑定 AsyncLocalStorage，handler 内深层异步代码可用 context.current() 读取。
            const ctx = this._callContext(f, parsed, auth.principal);
            ctx.spanId = spanId;
            const handlerPromise = Promise.resolve().then(() =>
              callCtx.runWith(ctx, () => h(parsed.paramTypes, parsed.paramBytes, ctx)));
            if (this._handlerTimeoutMs > 0) {
              let timer;
              const timeoutPromise = new Promise((resolve) => {
                timer = setTimeout(() => resolve({ timedOut: true }), this._handlerTimeoutMs);
              });
              let outcome;
              try {
                outcome = await Promise.race([
                  handlerPromise.then(
                    (value) => ({ value }),
                    (error) => ({ error }),
                  ),
                  timeoutPromise,
                ]);
              } finally {
                clearTimeout(timer);
              }
              if (outcome.timedOut) {
                timedOut = true;
                result = 'error';
                // handler 仍在运行：span 由它结束时收尾，这里先标记超时原因。
                if (!spanError) spanError = new tracing.HandlerTimeoutError();
                this._log('warn', 'rpc handler timeout', {
                  service: parsed.serviceKey, method: parsed.methodName,
                  requestId: String(f.requestId), timeout: this._handlerTimeoutMs,
                });
                body = wire.buildErrorResponse('TIMEOUT',
                  'handler timeout after ' + this._handlerTimeoutMs + 'ms');
                // 超时响应先返回，但原始 handler 仍可能运行；只有它真正结束后才释放
                // inflight，避免超时后的慢调用被背压统计忽略。迟到结果不再写响应。
                handlerPromise.then(
                  () => {
                    releaseInflightOnce();
                    this._endSpan(span, spanError);
                  },
                  (e) => {
                    this._log('warn', 'rpc handler panic after timeout', {
                      service: parsed.serviceKey, method: parsed.methodName,
                      requestId: String(f.requestId), panic: String(e && e.message || e),
                    });
                    releaseInflightOnce();
                    this._endSpan(span, spanError);
                  },
                ).catch(() => {});
              } else if ('error' in outcome) {
                throw outcome.error;
              } else {
                const encoded = this._encodeUnaryResponse(outcome.value, f.requestId);
                body = encoded.body;
                if (!encoded.ok) {
                  result = 'error';
                  spanError = spanError || new Error('encode response failed');
                }
              }
            } else {
              const value = await handlerPromise;
              const encoded = this._encodeUnaryResponse(value, f.requestId);
              body = encoded.body;
              if (!encoded.ok) {
                result = 'error';
                spanError = spanError || new Error('encode response failed');
              }
            }
          } catch (e) {
            result = 'error';
            spanError = e;
            this._log('warn', 'rpc handler panic',
              { requestId: String(f.requestId), panic: String(e && e.message || e) });
            body = wire.buildErrorResponse('UNKNOWN', String(e && e.message || e));
          }
        }
      }
    } catch (e) {
      result = 'error';
      if (!parsed) {
        this._log('warn', 'rpc reject: malformed request', {
          requestId: String(f.requestId), error: String(e && e.message || e),
        });
        body = wire.buildErrorResponse('BAD_REQUEST',
          'malformed request: ' + String(e && e.message || e));
      } else {
        this._log('warn', 'rpc handler panic',
          { requestId: String(f.requestId), panic: String(e && e.message || e) });
        body = wire.buildErrorResponse('UNKNOWN', String(e && e.message || e));
      }
    } finally {
      metrics.serverRequestDone(svc, mth, result, start);
      metrics.serverRequestEnd();
      if (!timedOut) {
        releaseInflightOnce();
        // 未超时：handler 或准入拒绝已经结束，这里收尾（无 handler 错误时按 result 判定）。
        this._endSpan(span, spanError || (result === 'success' ? null : new tracing.RejectedError()));
      }
    }
    const resp = new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId, body });
    try { sock.write(this._encode(resp)); } catch (_) {}
  }

  _encodeUnaryResponse(value, requestId) {
    try {
      const body = wire.buildResponse(value);
      if (body.length > MAX_BODY_LENGTH) {
        throw new RangeError(
          'bodyLength ' + body.length + ' exceeds limit ' + MAX_BODY_LENGTH);
      }
      return { ok: true, body };
    } catch (e) {
      this._log('warn', 'rpc response encode failed',
        { requestId: String(requestId), error: String(e && e.message || e) });
      return {
        ok: false,
        body: wire.buildErrorResponse('SERIALIZE', 'provider failed to encode response'),
      };
    }
  }

  _handleStreamOpen(sock, f, bidiStreams, streamSenders) {
    if (f.serializeType !== SERIALIZE_PROTOBUF) {
      this._log('warn', 'rpc reject: unsupported serializeType',
        { requestId: String(f.requestId), streamId: f.streamId, serializeType: f.serializeType });
      this._traceStreamRejected(f, null, null, 'SERIALIZE',
        'provider does not accept ' + _serializeTypeName(f.serializeType));
      this._sendRst(sock, f, 'SERIALIZE',
        'provider does not accept ' + _serializeTypeName(f.serializeType));
      return;
    }
    if (this._draining) {
      this._log('warn', 'rpc reject: draining',
        { requestId: String(f.requestId), streamId: String(f.streamId) });
      this._traceStreamRejected(f, null, null, 'NETWORK', 'server draining');
      this._sendRst(sock, f, 'NETWORK', 'server draining');
      return;
    }
    if (!this._acquireInflight()) {
      this._log('warn', 'rpc reject: inflight full', {
        requestId: String(f.requestId), streamId: String(f.streamId), inflight: this._inflight,
      });
      this._traceStreamRejected(f, null, null, 'LIMIT', 'server busy');
      this._sendRst(sock, f, 'LIMIT', 'server busy');
      return;
    }
    // 流从 STREAM_OPEN 起占用一个全局 inflight 名额，直到 handler 结束才归还；
    // 服务/方法级额度按需叠加。早退路径在 finally 归还，成功路径把归还交给流的 finally。
    let released = false;
    let releaseLimit = null;
    let transferred = false;
    const releaseStream = () => {
      if (released) return;
      released = true;
      if (releaseLimit) {
        const release = releaseLimit;
        releaseLimit = null;
        release();
      }
      this._releaseInflight();
    };
    try {
      let parsed;
      try { parsed = wire.parseRequest(f.body); }
      catch (e) {
        this._traceStreamRejected(f, null, null, 'BAD_REQUEST', 'parse request: ' + e.message);
        this._sendRst(sock, f, 'BAD_REQUEST', 'parse request: ' + e.message);
        return;
      }
      const key = parsed.serviceKey + '#' + parsed.methodName;
      const auth = this._authorize(f, parsed);
      if (auth.code) {
        this._log('warn', 'rpc auth rejected', {
          requestId: String(f.requestId), service: parsed.serviceKey,
          method: parsed.methodName, code: auth.code,
        });
        this._traceStreamRejected(f, parsed.serviceKey, parsed.methodName, auth.code, auth.message);
        this._sendRst(sock, f, auth.code, auth.message);
        return;
      }
      const slot = this._admitInflightLimits(parsed.serviceKey, parsed.methodName);
      if (!slot.ok) {
        this._log('warn', 'rpc reject: inflight limit full', {
          requestId: String(f.requestId), service: parsed.serviceKey,
          method: parsed.methodName, scope: slot.scope,
        });
        this._traceStreamRejected(f, parsed.serviceKey, parsed.methodName, 'LIMIT', 'server busy');
        this._sendRst(sock, f, 'LIMIT', 'server busy');
        return;
      }
      releaseLimit = slot.release || null;
      if (!this._admitRateLimit(parsed)) {
        this._traceStreamRejected(f, parsed.serviceKey, parsed.methodName, 'LIMIT', 'rate limited');
        this._sendRst(sock, f, 'LIMIT', 'rate limited'); return;
      }
      const bidiOpts = this._bidiHandlers.get(key);
      if (bidiOpts) {
        const recv = {
          newMsg: bidiOpts.newMsg, queue: [], waiters: [], closed: false,
          queueLimit: this._bidiRecvQueue, queueBytes: 0,
          bufferLimit: this._bidiRecvBufferBytes,
        };
        bidiStreams.set(Number(f.streamId), recv);
        const sender = this._makeSender(sock, f);
        streamSenders.set(Number(f.streamId), sender);
        const ctx = this._callContext(f, parsed, auth.principal);
        const { span, traceId, spanId } = this._startStreamSpan(f, parsed.serviceKey, parsed.methodName);
        ctx.traceId = traceId;
        ctx.spanId = spanId;
        transferred = true;
        let handlerErr = null;
        Promise.resolve()
          .then(() => callCtx.runWith(ctx, () => bidiOpts.handle(recv, sender, ctx)))
          .then(() => sender.close(), (e) => { handlerErr = e; sender.error(e); })
          .finally(() => {
            bidiStreams.delete(Number(f.streamId));
            streamSenders.delete(Number(f.streamId));
            recv.closed = true;
            while (recv.waiters.length) recv.waiters.shift()(null);
            // 客户端取消/断连时 sender 已置 cancelled，Span 用取消原因收尾。
            this._endStreamSpan(span, sender, handlerErr
              || (sender.isCancelled() ? new Error('client cancelled stream') : null));
            releaseStream();
          });
        return;
      }
      const streamH = this._streamHandlers.get(key);
      if (streamH) {
        const sender = this._makeSender(sock, f);
        streamSenders.set(Number(f.streamId), sender);
        const ctx = this._callContext(f, parsed, auth.principal);
        const { span, traceId, spanId } = this._startStreamSpan(f, parsed.serviceKey, parsed.methodName);
        ctx.traceId = traceId;
        ctx.spanId = spanId;
        transferred = true;
        let handlerErr = null;
        Promise.resolve()
          .then(() => callCtx.runWith(ctx,
            () => streamH(parsed.paramTypes, parsed.paramBytes, sender, ctx)))
          .then(() => sender.close(), (e) => { handlerErr = e; sender.error(e); })
          .finally(() => {
            streamSenders.delete(Number(f.streamId));
            this._endStreamSpan(span, sender, handlerErr
              || (sender.isCancelled() ? new Error('client cancelled stream') : null));
            releaseStream();
          });
        return;
      }
      this._traceStreamRejected(f, parsed.serviceKey, parsed.methodName, 'BAD_REQUEST',
        'no method ' + parsed.methodName);
      this._sendRst(sock, f, 'BAD_REQUEST', 'no method ' + parsed.methodName);
    } finally {
      if (!transferred) releaseStream();
    }
  }

  _deliverBidiData(f, bidiStreams, streamSenders) {
    const id = Number(f.streamId);
    const recv = bidiStreams.get(id);
    if (!recv || !recv.newMsg || recv.closed) return;
    let msg;
    try { msg = recv.newMsg().$type.decode(f.body); } catch (_) { return; }
    if (recv.waiters.length) recv.waiters.shift()(msg);
    else if (recv.queueLimit > 0 && recv.queue.length >= recv.queueLimit) {
      // 业务迟迟不 recv 时不能阻塞读循环，也不能无界缓存：结束该流并回 LIMIT，
      // 同连接上的 unary、心跳和其他流继续由读循环处理。
      this._failBidiRecv(recv, id, bidiStreams, streamSenders,
        'rpc bidi receive queue full', 'LIMIT: bidi receive queue full');
    } else if (recv.bufferLimit > 0 && recv.queueBytes + f.body.length > recv.bufferLimit) {
      // 条数没满但累计字节超限：单个大帧或一批中等帧同样会顶满进程内存。
      this._failBidiRecv(recv, id, bidiStreams, streamSenders,
        'rpc bidi receive buffer full', 'LIMIT: bidi receive buffer full');
    } else {
      recv.queue.push({ msg, size: f.body.length });
      recv.queueBytes += f.body.length;
    }
  }

  _failBidiRecv(recv, id, bidiStreams, streamSenders, logMsg, reason) {
    const err = new Error(reason);
    recv.closed = true;
    recv.error = err;
    bidiStreams.delete(id);
    while (recv.waiters.length) recv.waiters.shift()(null, err);
    const sender = streamSenders.get(id);
    if (sender) sender.error(err);
    this._log('warn', logMsg, {
      streamId: String(id), queueSize: recv.queueLimit,
      bufferBytes: recv.bufferLimit,
    });
  }

  _closeBidiRecv(f, bidiStreams) {
    const recv = bidiStreams.get(Number(f.streamId));
    if (!recv) return;
    recv.closed = true;
    while (recv.waiters.length) recv.waiters.shift()(null);
  }

  _makeSender(sock, f) {
    let seq = 0;
    let cancelled = false;
    let terminal = false;
    const encodeFrame = (frame) => this._encode(frame);
    const log = this._log;
    const maxBuffered = () => this._maxStreamBufferedBytes;
    const drainWaiters = new Set();
    const settleDrains = (err) => {
      for (const waiter of Array.from(drainWaiters)) waiter.settle(err);
      drainWaiters.clear();
    };
    const drain = () => new Promise((resolve, reject) => {
      if (cancelled) {
        reject(new StreamCancelledError());
        return;
      }
      if (terminal) {
        reject(new StreamWriteError('stream already terminated'));
        return;
      }
      if (sock.destroyed) {
        reject(new StreamWriteError('connection unavailable'));
        return;
      }
      if (!sock.writableNeedDrain && sock.writableLength === 0) {
        resolve();
        return;
      }
      let cleanup = () => {};
      const waiter = {
        settle: (err) => {
          cleanup();
          if (err) reject(err); else resolve();
        },
      };
      cleanup = () => {
        sock.off('drain', onDrain);
        sock.off('close', onClose);
        sock.off('error', onError);
        drainWaiters.delete(waiter);
      };
      const onDrain = () => waiter.settle(null);
      const onClose = () => waiter.settle(new StreamWriteError('connection closed while draining'));
      const onError = (e) => waiter.settle(e);
      drainWaiters.add(waiter);
      sock.once('drain', onDrain);
      sock.once('close', onClose);
      sock.once('error', onError);
    });
    const fail = (err) => {
      if (terminal || cancelled) return;
      terminal = true;
      settleDrains(err);
      const reset = _resetCodeAndMessage(err);
      this._writeReset(sock, f, reset.code, reset.message);
    };
    const sender = {
      cancel() {
        cancelled = true;
        settleDrains(new StreamCancelledError());
      },
      isCancelled() { return cancelled; },
      isClosed() { return terminal; },
      /** 已推送的 STREAM_DATA 帧数，供链路追踪在流结束时写标签。 */
      dataFrames() { return seq; },
      /**
       * 推一条 STREAM_DATA。返回 false 表示 socket 缓冲已满，生产者应
       * await sender.drain() 或改用 await sender.sendAsync(msg)。
       * 编码失败、连接写失败、缓冲超过上限都会先回 STREAM_RST 再抛错，
       * 让 handler 立即停止，后续 close() 也不会把截断数据伪装成正常结束。
       */
      send(msg) {
        if (cancelled) throw new StreamCancelledError();
        if (terminal) throw new StreamWriteError('stream already terminated');
        seq++;
        let wire;
        try {
          const body = msg.$type.encode(msg).finish();
          const fr = new Frame({
            frameType: FRAME_STREAM_DATA, streamId: f.streamId,
            requestId: f.requestId, sequence: seq, body: Buffer.from(body),
          });
          wire = encodeFrame(fr);
        } catch (e) {
          fail(e);
          throw e;
        }
        let flushed;
        try {
          flushed = sock.write(wire);
        } catch (e) {
          terminal = true;
          settleDrains(new StreamWriteError(
            'stream write failed: ' + String(e && e.message || e)));
          throw e;
        }
        if (!flushed) {
          const limit = maxBuffered();
          if (limit > 0 && sock.writableLength > limit) {
            const e = new StreamBufferFullError(limit);
            fail(e);
            throw e;
          }
        }
        return flushed;
      },
      /** send 的背压友好版本：缓冲未满时同步返回，写缓冲满时等 drain。 */
      async sendAsync(msg) {
        if (sender.send(msg)) return;
        await drain();
      },
      drain,
      close() {
        if (cancelled || terminal) return;
        terminal = true;
        settleDrains(new StreamWriteError('stream closed'));
        const fr = new Frame({
          frameType: FRAME_STREAM_CLOSE, streamId: f.streamId, requestId: f.requestId,
        });
        try { sock.write(encodeFrame(fr)); } catch (e) {
          log('warn', 'rpc stream close write failed',
            { streamId: String(f.streamId), error: String(e && e.message || e) });
        }
      },
      /** 以 STREAM_RST 终止流；重复调用幂等。 */
      error(err) {
        fail(err);
      },
    };
    return sender;
  }

  _cancelStream(f, bidiStreams, streamSenders) {
    const id = Number(f.streamId);
    const reason = (f.attachments && f.attachments.error) || 'client cancelled stream';
    const sender = streamSenders.get(id);
    if (sender) {
      streamSenders.delete(id);
      sender.cancel();
    }
    const recv = bidiStreams.get(id);
    if (recv) {
      bidiStreams.delete(id);
      recv.closed = true;
      recv.error = new Error(reason);
      while (recv.waiters.length) recv.waiters.shift()(null, recv.error);
      this._log('info', 'rpc bidi stream cancelled by client',
        { streamId: String(f.streamId), reason });
      return;
    }
    if (sender) {
      this._log('info', 'rpc server stream cancelled by client',
        { streamId: String(f.streamId), reason });
    }
  }

  _sendRst(sock, f, code, message) {
    // error 保留 "CODE: message" 文案，兼容只读取 error 的客户端；
    // errorCode 单独提供结构化错误码。
    this._writeReset(sock, f, code, code + ': ' + message);
  }

  // 构造并写出 STREAM_RST。附件超过 64 KiB 时替换为固定短串，保证终止帧一定可发送。
  _writeReset(sock, f, code, message) {
    const safeCode = /^[A-Z][A-Z0-9_]{0,31}$/.test(String(code)) ? String(code) : 'UNKNOWN';
    const build = (attachments) => this._encode(new Frame({
      frameType: FRAME_STREAM_RST, streamId: f.streamId, requestId: f.requestId,
      attachments,
    }));
    let wire;
    try {
      wire = build({ errorCode: safeCode, error: message });
    } catch (e) {
      if (!(e instanceof FrameTooLargeError)) {
        this._log('warn', 'rpc stream reset encode failed',
          { streamId: String(f.streamId), error: String(e && e.message || e) });
        return;
      }
      try {
        wire = build({ errorCode: safeCode, error: RST_MESSAGE_TOO_LONG });
      } catch (fallbackError) {
        this._log('warn', 'rpc stream reset encode failed',
          { streamId: String(f.streamId), error: String(fallbackError && fallbackError.message || fallbackError) });
        return;
      }
    }
    try {
      sock.write(wire);
    } catch (e) {
      this._log('warn', 'rpc stream reset write failed',
        { streamId: String(f.streamId), error: String(e && e.message || e) });
    }
  }
}

// recv 的异步取消息：返回 Promise，resolve 一条 msg 或 null（EOF）。
function recvAsync(recv) {
  if (recv.queue.length) {
    const entry = recv.queue.shift();
    recv.queueBytes -= entry.size;
    return Promise.resolve(entry.msg);
  }
  if (recv.error) return Promise.reject(recv.error);
  if (recv.closed) return Promise.resolve(null);
  return new Promise((resolve, reject) => recv.waiters.push((msg, err) => {
    if (err) reject(err); else resolve(msg);
  }));
}

function _localAdvertiseHost() {
  const interfaces = os.networkInterfaces();
  for (const addresses of Object.values(interfaces)) {
    for (const item of addresses || []) {
      if (!item.internal && item.family === 'IPv4') return item.address;
    }
  }
  for (const addresses of Object.values(interfaces)) {
    for (const item of addresses || []) {
      if (!item.internal && item.family === 'IPv6') return item.address;
    }
  }
  return '127.0.0.1';
}

class StreamCancelledError extends Error {
  constructor() {
    super('stream cancelled by client');
    this.name = 'StreamCancelledError';
  }
}

module.exports = {
  Server, recvAsync, StreamCancelledError, StreamWriteError, StreamBufferFullError,
};
