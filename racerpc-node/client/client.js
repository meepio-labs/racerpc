'use strict';

// Unary RPC 客户端，与 Java native / Go / Python client 互通。
// 长连接 + requestId 配对 + 读循环半包累积。

const net = require('node:net');
const tls = require('node:tls');
const { EventEmitter } = require('node:events');

const { Frame, encode, decode, FRAME_REQUEST, FRAME_RESPONSE,
  FRAME_HEARTBEAT_PING, FRAME_HEARTBEAT_PONG,
  FRAME_STREAM_OPEN, FRAME_STREAM_DATA, FRAME_STREAM_CLOSE, FRAME_STREAM_RST,
  COMPRESS_NONE, COMPRESS_GZIP, DEFAULT_COMPRESS_MIN_BYTES,
  ShortReadError, MagicMismatchError } = require('../frame/frame.js');
const wire = require('../wire/wire.js');
const metrics = require('../metrics/metrics.js');
const callCtx = require('../context/context.js');
const tracing = require('../tracing.js');
const { defaultLogger } = require('../logging/logging.js');

// 与 Java 对齐：单条连接上未完成的 unary 与流共享该上限。
const DEFAULT_MAX_PENDING = 1024;
// 每条双向流入站队列默认上限，与 Java BidiStream / Go / Python 的 64 条对齐。
const DEFAULT_STREAM_RECV_QUEUE = 64;
// 每条双向流入站队列默认字节预算，与 Java / Go / Python 的 32MiB 对齐。
const DEFAULT_STREAM_RECV_BUFFER_BYTES = 32 * 1024 * 1024;

/**
 * 把单次调用的 opts 归一成 attachments 片段。
 * opts.metadata 直接使用，opts.context（CallContext）走它的 attachments()。
 */
function _callMetadata(opts) {
  if (!opts) return {};
  if (opts.context && typeof opts.context.attachments === 'function') {
    return opts.context.attachments();
  }
  return opts.metadata || {};
}

function _normalizeCompression(value) {
  if (value === undefined || value === null || value === 'none' || value === COMPRESS_NONE) {
    return COMPRESS_NONE;
  }
  if (value === 'gzip' || value === COMPRESS_GZIP) return COMPRESS_GZIP;
  throw new RangeError('unsupported rpc compression: ' + value + ' (supported: none, gzip)');
}

class RpcError extends Error {
  constructor(code, message) {
    super('rpc error: ' + code + ': ' + message);
    this.code = code;
    this.name = 'RpcError';
  }
}

// 流结束或连接断开时唤醒阻塞在 drain() 的生产者，避免 handler/调用方永久挂起。
function _settleDrains(st, err) {
  if (!st || !st.drainWaiters) return;
  for (const waiter of Array.from(st.drainWaiters)) waiter.settle(err);
  st.drainWaiters.clear();
}

class Client {
  constructor(addr, opts) {
    opts = opts || {};
    this.addr = addr; // [host, port] or {host, port}
    const connOpts = Array.isArray(addr) ? { host: addr[0], port: addr[1] } : addr;
    // 默认 WARN 级别写 stderr，opts.logger 可注入 fn(level, msg, fields)。
    this._log = typeof opts.logger === 'function' ? opts.logger : defaultLogger;
    // 直连客户端默认自动重连，只有显式传 false 才关闭。
    this._autoReconnect = opts.autoReconnect !== false;
    this._reconnectInitialMs = opts.reconnectInitialMs || 100;
    this._reconnectMaxMs = opts.reconnectMaxMs || 30000;
    // TLS options are passed to node:tls for every initial connect and reconnect.
    this._tls = opts.tls || null;
    // 随每次调用发送的 attachments（authToken/caller/traceId 等）；路由键由框架覆盖。
    this._metadata = Object.assign({}, opts.metadata || {});
    // 链路追踪钩子：{ startSpan(name, traceId, spanId) -> { end(err) } }，null 表示不采集。
    this._tracer = opts.tracer || null;
    // 出站正文压缩。attachments 始终明文；GZIP 只作用于 body。
    this._compress = _normalizeCompression(opts.compress);
    this._compressMinBytes = opts.compressMinBytes ?? DEFAULT_COMPRESS_MIN_BYTES;
    if (!Number.isInteger(this._compressMinBytes)) {
      throw new RangeError('invalid compressMinBytes');
    }
    this._heartbeatInterval = opts.heartbeatIntervalMs ?? 30000;
    this._heartbeatTimeout = opts.heartbeatTimeoutMs ?? 5000;
    // 单次 unary 调用的等待上限，覆盖建连与重连前的排队时间
    this._callTimeoutMs = opts.callTimeoutMs ?? 10000;
    if (!Number.isInteger(this._callTimeoutMs) || this._callTimeoutMs < 1) {
      throw new RangeError('invalid call timeout');
    }
    for (const [duration, minimum] of [[this._heartbeatInterval, 0], [this._heartbeatTimeout, 1]]) {
      if (!Number.isInteger(duration) || duration < minimum || duration > 2147483647) {
        throw new RangeError('invalid heartbeat timer duration');
      }
    }
    this._heartbeatTimer = null;
    this._probeId = null;
    this._reconnecting = false;
    this._reconnectTimer = null;
    this._nextId = 1n;
    this._pending = new Map(); // requestId(BigInt) -> {resolve, reject, timer}
    this._streams = new Map(); // streamId(Number) -> streamState
    this._maxPending = opts.maxPending ?? DEFAULT_MAX_PENDING;
    if (!Number.isInteger(this._maxPending)) {
      throw new RangeError('invalid maxPending');
    }
    this._streamRecvQueue = opts.streamRecvQueue ?? DEFAULT_STREAM_RECV_QUEUE;
    if (!Number.isInteger(this._streamRecvQueue) || this._streamRecvQueue < 1) {
      throw new RangeError('invalid streamRecvQueue');
    }
    this._streamRecvBufferBytes = opts.streamRecvBufferBytes ?? DEFAULT_STREAM_RECV_BUFFER_BYTES;
    if (!Number.isInteger(this._streamRecvBufferBytes) || this._streamRecvBufferBytes < 1) {
      throw new RangeError('invalid streamRecvBufferBytes');
    }
    this._buf = Buffer.alloc(0);
    this._closed = false; // 主动 close 后永久 true，阻止重连
    this._sock = this._connect(connOpts, this.addr);
  }

  _connect(connOpts, dialAddr) {
    const sock = this._newSocket(connOpts);
    this._attachSocket(sock, false);
    sock.once(this._tls ? 'secureConnect' : 'connect', () => {
      this._log('info', 'rpc connected', { addr: dialAddr });
      this._armHeartbeat(sock);
    });
    return sock;
  }

  _newSocket(connOpts) {
    if (!this._tls) return net.connect(connOpts);
    return tls.connect(Object.assign({}, this._tls, connOpts));
  }

  _attachSocket(sock, connected = true) {
    if (!connected) sock.once('connect', () => { connected = true; });
    sock.on('data', chunk => { if (this._sock === sock) this._onData(chunk); });
    sock.on('error', e => this._log('warn', connected ? 'rpc connection error' : 'rpc dial failed',
      { addr: this.addr, err: e.message }));
    sock.once('close', () => {
      if (this._sock !== sock) return;
      clearTimeout(this._heartbeatTimer);
      this._heartbeatTimer = null;
      this._probeId = null;
      this._failAll('connection closed');
    });
  }

  _armHeartbeat(sock) {
    if (!this._heartbeatInterval || this._closed || sock.destroyed) return;
    if (this._heartbeatTimer) {
      this._heartbeatTimer.refresh();
      return;
    }
    this._heartbeatTimer = setTimeout(() => {
      if (this._sock !== sock || sock.destroyed) return;
      this._probeId = this._nextId++;
      this._heartbeatTimer = setTimeout(() => sock.destroy(new Error('heartbeat timeout')),
        this._heartbeatTimeout).unref();
      sock.write(this._encode(new Frame({ frameType: FRAME_HEARTBEAT_PING, requestId: this._probeId })));
    }, this._heartbeatInterval).unref();
  }

  isReconnecting() {
    return this._reconnecting;
  }

  /** 替换随每次调用发送的 attachments。 */
  setMetadata(metadata) {
    this._metadata = Object.assign({}, metadata || {});
  }

  /** 返回 attachments 快照。 */
  getMetadata() {
    return Object.assign({}, this._metadata);
  }

  /**
   * 限制单连接上未完成的 unary 与流数量，<=0 表示不限。
   * 与 Java setConnectionLimits 的 pendingPerConnection 语义一致。
   */
  setMaxPending(n) {
    if (!Number.isInteger(n)) throw new RangeError('invalid maxPending');
    this._maxPending = n;
  }

  /**
   * 设置每条双向流入站队列的消息条数上限，必须为正整数。
   * 业务不读取、队列满时该流以 LIMIT 终止，同连接上的其他调用不受影响。
   */
  setStreamRecvQueue(n) {
    if (!Number.isInteger(n) || n < 1) throw new RangeError('invalid streamRecvQueue');
    this._streamRecvQueue = n;
  }

  /**
   * 设置每条双向流入站队列的字节预算，必须为正整数。
   * 条数没到但累计字节超限时同样以 LIMIT 终止该流，同连接上的其他调用不受影响。
   */
  setStreamRecvBufferBytes(n) {
    if (!Number.isInteger(n) || n < 1) throw new RangeError('invalid streamRecvBufferBytes');
    this._streamRecvBufferBytes = n;
  }

  _hasCapacity() {
    if (this._maxPending < 1) return true;
    // 只统计仍在收发的流；已收到 CLOSE/RST 的流不再占用配额。
    let activeStreams = 0;
    for (const st of this._streams.values()) {
      if (!st.ended) activeStreams++;
    }
    return this._pending.size + activeStreams < this._maxPending;
  }

  /**
   * 合并静态 metadata、本次调用附加的 metadata 与路由 key。
   * 优先级从低到高：setMetadata < 调用参数 metadata < 路由 key（框架覆盖）。
   */
  _attachments(serviceKey, methodName, extra) {
    return Object.assign({}, this._metadata, extra || {}, { serviceKey, methodName });
  }

  /** 替换链路追踪钩子，null 表示关闭采集。对之后发起的调用生效。 */
  setTracer(tracer) { this._tracer = tracer || null; }

  /**
   * 为本次调用确定 traceId/spanId 并开启 span。
   * 优先沿用上游注入值，缺失时本端生成，与 Java TracingClusterInvoker 语义一致。
   * 未配置 tracer 时只透传 ID 不采集，下游仍能拿到可串联的 traceId。
   */
  _startTrace(serviceKey, methodName, extra) {
    const merged = Object.assign({}, this._metadata, extra || {});
    const traceId = merged[callCtx.TRACE_ID] || tracing.newTraceId();
    const spanId = merged[callCtx.SPAN_ID] || tracing.newSpanId();
    let span = null;
    if (this._tracer) {
      try {
        span = this._tracer.startSpan(serviceKey + '#' + methodName, traceId, spanId);
      } catch (e) {
        // 追踪实现异常不能中断业务调用：降级为只透传 ID。
        this._log('warn', 'tracer startSpan failed', { err: String(e && e.message || e) });
      }
    }
    let ended = false;
    return {
      traceId,
      spanId,
      // 语义标签是可选的：tracer 返回的 span 不提供 tag 时静默忽略。
      tag: (key, value) => {
        if (!span || typeof span.tag !== 'function') return;
        try {
          span.tag(key, value);
        } catch (e) {
          this._log('warn', 'tracer span tag failed', { err: String(e && e.message || e) });
        }
      },
      end: (err) => {
        if (!span || ended) return;
        ended = true;
        try {
          span.end(err);
        } catch (e) {
          this._log('warn', 'tracer span end failed', { err: String(e && e.message || e) });
        }
      },
    };
  }

  /**
   * 为一条流开启 Span。流式调用按"一条流一个 Span"采集：STREAM_DATA 只累加计数，
   * 流终止时一次性写入标签并关闭，避免每帧都触发追踪后端上报。
   */
  _startStreamTrace(serviceKey, methodName, extra) {
    const trace = this._startTrace(serviceKey, methodName, extra);
    trace.tag('serviceKey', serviceKey);
    trace.tag('method', methodName);
    trace.tag('streamRole', 'consumer');
    return trace;
  }

  /** 结束流式 Span；重复调用只生效一次。 */
  _endStreamTrace(st, err) {
    if (!st || !st.trace) return;
    st.trace.tag('stream', 'true');
    st.trace.tag('streamDataFrames', String(st.dataFrames || 0));
    st.trace.end(err || null);
  }

  _encode(frame) {
    return encode(frame, this._compress, this._compressMinBytes);
  }

  // args: array of proto.Message；outCtor: 返回值类型的构造器（用于 new）
  // opts: { metadata, context, timeoutMs }。前两项透传 traceId 等上下文，
  // timeoutMs 覆盖本次调用的等待上限（治理层按剩余预算传入）。
  call(serviceKey, methodName, args, outCtor, opts) {
    const start = Date.now();
    let result = 'success';
    let trace = null; // 在 Promise 执行器里赋值，供 then/catch 收尾
    return new Promise((resolve, reject) => {
      if (this._closed) return reject(new Error('client closed'));
      const timeoutMs = opts && opts.timeoutMs !== undefined ? opts.timeoutMs : this._callTimeoutMs;
      if (!Number.isInteger(timeoutMs) || timeoutMs < 1) {
        return reject(new RangeError('invalid timeoutMs'));
      }
      if (!this._hasCapacity()) {
        result = 'error';
        metrics.clientRequestDone(serviceKey, methodName, result, start);
        return reject(new RpcError('LIMIT', 'client connection pending limit reached'));
      }
      const body = wire.buildRequest(serviceKey, methodName, args);
      const reqId = this._nextId++;
      const extra = _callMetadata(opts);
      trace = this._startTrace(serviceKey, methodName, extra);
      // 本次调用的 trace 上下文并入 attachments，下游据此延续同一条链路。
      extra[callCtx.TRACE_ID] = trace.traceId;
      extra[callCtx.SPAN_ID] = trace.spanId;
      const frame = new Frame({
        frameType: FRAME_REQUEST, requestId: reqId, body,
        attachments: this._attachments(serviceKey, methodName, extra),
      });
      const entry = { resolve, reject, timer: null };
      this._pending.set(reqId, entry);
      entry.timer = setTimeout(() => {
        if (this._pending.delete(reqId)) {
          result = 'error';
          metrics.clientRequestDone(serviceKey, methodName, result, start);
          reject(new RpcError('TIMEOUT', 'rpc call timeout'));
        }
      }, timeoutMs);
      if (!this._sock || this._sock.destroyed) {
        // 重连中：立即失败
        if (this._pending.delete(reqId)) {
          if (entry.timer) clearTimeout(entry.timer);
          result = 'error';
          metrics.clientRequestDone(serviceKey, methodName, result, start);
          reject(new RpcError('NETWORK', 'connection unavailable: reconnecting'));
        }
        return;
      }
      try {
        this._sock.write(this._encode(frame));
      } catch (e) {
        // 编码失败（正文或附件超限等）要立刻归还待响应名额并清掉定时器，
        // 否则单连接上限会被一次失败调用占用到超时。
        this._pending.delete(reqId);
        if (entry.timer) clearTimeout(entry.timer);
        result = 'error';
        metrics.clientRequestDone(serviceKey, methodName, result, start);
        reject(e);
      }
    }).then((respFrame) => {
      const parsed = wire.parseResponse(respFrame.body);
      if (parsed.hasError) {
        result = 'error';
        metrics.clientRequestDone(serviceKey, methodName, result, start);
        throw new RpcError(parsed.errorCode, parsed.errorMessage);
      }
      metrics.clientRequestDone(serviceKey, methodName, result, start);
      if (trace) trace.end(null);
      if (outCtor && parsed.valueBytes && parsed.valueBytes.length > 0) {
        const Type = outCtor.$type || outCtor;
        const msg = Type.decode(parsed.valueBytes);
        return msg;
      }
      return null;
    }).catch((e) => {
      if (trace) trace.end(e);
      // 网络错误等（result 未必已记），确保 error 路径只记一次
      if (result !== 'error') {
        result = 'error';
        metrics.clientRequestDone(serviceKey, methodName, result, start);
      }
      throw e;
    });
  }

  close() {
    this._closed = true; // 阻止重连
    if (this._reconnectTimer) {
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = null;
    }
    this._reconnecting = false;
    try { if (this._sock) this._sock.destroy(); } catch (_) {}
  }

  // 发起 bidi/client-streaming 调用。返回 BidiStream。
  // newMsg: () => Type 用于反序列化入站消息。
  invokeBidiStream(serviceKey, methodName, args, newMsg, opts) {
    if (this._closed) return Promise.reject(new Error('client closed'));
    if (!this._hasCapacity()) {
      return Promise.reject(new RpcError('LIMIT', 'client connection pending limit reached'));
    }
    const body = wire.buildRequest(serviceKey, methodName, args);
    const reqId = this._nextId++;
    const streamId = Number(reqId & 0xFFFFFFFFn);
    const extra = _callMetadata(opts);
    const trace = this._startStreamTrace(serviceKey, methodName, extra);
    // traceId/spanId 随 STREAM_OPEN 透传，缺失时用本端生成的值，保证整条链路一致。
    extra[callCtx.TRACE_ID] = trace.traceId;
    extra[callCtx.SPAN_ID] = trace.spanId;
    const st = {
      newMsg, queue: [], waiters: [], ended: false,
      queueLimit: this._streamRecvQueue,
      queueBytes: 0, bufferLimit: this._streamRecvBufferBytes,
      trace, dataFrames: 0,
    };
    this._streams.set(streamId, st);
    const openFrame = new Frame({
      frameType: FRAME_STREAM_OPEN, streamId, requestId: reqId, body,
      attachments: this._attachments(serviceKey, methodName, extra),
    });
    if (!this._sock || this._sock.destroyed) {
      this._streams.delete(streamId);
      trace.end(new Error('connection unavailable: reconnecting'));
      return Promise.reject(new Error('connection unavailable: reconnecting'));
    }
    try {
      this._sock.write(this._encode(openFrame));
    } catch (e) {
      // 编码失败时摘掉流注册，避免流名额泄漏。
      this._streams.delete(streamId);
      trace.end(e);
      return Promise.reject(e);
    }
    const bs = new BidiStream(this, streamId, reqId, st);
    return Promise.resolve(bs);
  }

  _onData(chunk) {
    this._buf = this._buf.length === 0 ? chunk : Buffer.concat([this._buf, chunk]);
    while (true) {
      let result;
      try {
        result = decode(this._buf);
      } catch (e) {
        if (e instanceof ShortReadError) return;
        if (e instanceof MagicMismatchError) { this._sock.destroy(); return; }
        this._sock.destroy(); return;
      }
      this._buf = this._buf.subarray(result.consumed);
      const f = result.frame;
      if (this._probeId !== null && f.frameType === FRAME_HEARTBEAT_PONG && f.requestId === this._probeId) {
        clearTimeout(this._heartbeatTimer);
        this._heartbeatTimer = null;
        this._probeId = null;
      }
      if (this._probeId === null) this._armHeartbeat(this._sock);
      if (f.frameType === FRAME_RESPONSE) {
        const entry = this._pending.get(f.requestId);
        if (entry) {
          this._pending.delete(f.requestId);
          if (entry.timer) clearTimeout(entry.timer);
          entry.resolve(f);
        }
      } else if (f.frameType === FRAME_STREAM_DATA ||
                 f.frameType === FRAME_STREAM_CLOSE ||
                 f.frameType === FRAME_STREAM_RST) {
        this._deliverStream(f);
      } else {
        // 未知帧类型：新版本服务端可能引入新帧，decode 已按长度切好帧，跳过并告警即可。
        this._log('warn', 'ignoring unsupported RACE frame type', {
          frameType: f.frameType, requestId: f.requestId,
        });
      }
    }
  }

  _deliverStream(f) {
    const st = this._streams.get(Number(f.streamId));
    if (!st) return;
    if (f.frameType === FRAME_STREAM_DATA) {
      if (st.ended) return;
      st.dataFrames += 1;
      let msg;
      try { msg = st.newMsg().$type.decode(f.body); } catch (e) {
        st.ended = true;
        st.error = new Error('unmarshal stream data: ' + String(e && e.message || e));
        this._endStreamTrace(st, st.error);
        _settleDrains(st, st.error);
        while (st.waiters.length) st.waiters.shift()(null, st.error);
        return;
      }
      if (st.waiters.length) st.waiters.shift()(msg, null);
      else if (st.queueLimit > 0 && st.queue.length >= st.queueLimit) {
        this._failStreamOverflow(f, st, 'queue');
      } else {
        const size = f.body ? f.body.length : 0;
        if (st.bufferLimit > 0 && st.queueBytes + size > st.bufferLimit) {
          this._failStreamOverflow(f, st, 'buffer');
          return;
        }
        st.queue.push({ msg, size });
        st.queueBytes += size;
      }
    } else if (f.frameType === FRAME_STREAM_CLOSE) {
      st.ended = true;
      this._endStreamTrace(st, null);
      _settleDrains(st, new Error('stream closed while draining'));
      while (st.waiters.length) st.waiters.shift()(null, null);
    } else if (f.frameType === FRAME_STREAM_RST) {
      const err = new Error((f.attachments && f.attachments.error) || 'stream reset');
      st.ended = true;
      this._endStreamTrace(st, err);
      _settleDrains(st, err);
      // RST 可能先于 recv() 到达：保留错误，后续 recv() 直接拒绝而不是当成正常 EOF。
      st.error = err;
      while (st.waiters.length) st.waiters.shift()(null, err);
    }
  }

  /**
   * 业务迟迟不 recv 时不能无界缓存：结束该流并回 RST，读循环继续服务
   * 同连接上的 unary、心跳和其他流。已缓存消息仍可先被读完。
   */
  _failStreamOverflow(f, st, kind) {
    const bufferFull = kind === 'buffer';
    const reason = bufferFull
      ? 'bidi receive buffer full, stream reset'
      : 'bidi receive queue full, stream reset';
    const err = new Error('LIMIT: ' + reason);
    st.ended = true;
    st.error = err;
    this._endStreamTrace(st, err);
    _settleDrains(st, err);
    try {
      const reset = new Frame({
        frameType: FRAME_STREAM_RST, streamId: Number(f.streamId),
        requestId: f.requestId,
        attachments: { errorCode: 'LIMIT', error: reason },
      });
      this._sock.write(this._encode(reset));
    } catch (_) {}
    if (bufferFull) {
      this._log('warn', 'rpc client bidi receive buffer full',
        { streamId: String(f.streamId), bufferBytes: st.bufferLimit });
    } else {
      this._log('warn', 'rpc client bidi receive queue full',
        { streamId: String(f.streamId), queueSize: st.queueLimit });
    }
  }

  _failAll(reason) {
    // 连接丢失：失败所有在途请求与流，不置 _closed（保留以允许重连后继续调用）。
    for (const [id, entry] of this._pending) {
      this._pending.delete(id);
      if (entry.timer) clearTimeout(entry.timer);
      entry.reject(new RpcError('NETWORK', reason));
    }
    for (const st of this._streams.values()) {
      if (st.ended) continue;
      st.error = new Error(reason);
      st.ended = true;
      this._endStreamTrace(st, st.error);
      _settleDrains(st, st.error);
      while (st.waiters.length) st.waiters.shift()(null, st.error);
    }
    this._streams.clear();
    if (this._closed || !this._autoReconnect) return;
    this._scheduleReconnect();
  }

  _scheduleReconnect() {
    if (this._reconnecting || this._closed) return;
    this._reconnecting = true;
    let backoff = this._reconnectInitialMs;
    const attempt = () => {
      if (this._closed) { this._reconnecting = false; return; }
      const connOpts = Array.isArray(this.addr)
        ? { host: this.addr[0], port: this.addr[1] } : this.addr;
      const sock = this._newSocket(connOpts);
      sock.once(this._tls ? 'secureConnect' : 'connect', () => {
        if (this._closed) { sock.destroy(); this._reconnecting = false; return; }
        this._sock = sock;
        this._buf = Buffer.alloc(0);
        sock.removeListener('error', retry);
        this._attachSocket(sock);
        this._armHeartbeat(sock);
        this._log('info', 'rpc connected', { addr: this.addr });
        this._reconnecting = false;
      });
      const retry = (e) => {
        if (this._closed) return;
        // 连接失败：指数退避重试
        this._log('warn', 'rpc dial failed',
          { addr: this.addr, err: String(e && e.message || e) });
        backoff = Math.min(backoff * 2, this._reconnectMaxMs);
        this._reconnectTimer = setTimeout(attempt, backoff);
        if (typeof this._reconnectTimer.unref === 'function') this._reconnectTimer.unref();
      };
      sock.once('error', retry);
    };
    this._reconnectTimer = setTimeout(attempt, backoff);
    if (typeof this._reconnectTimer.unref === 'function') this._reconnectTimer.unref();
  }
}

class BidiStream {
  constructor(client, streamId, reqId, st) {
    this._client = client;
    this._sock = client._sock;
    this._streamId = streamId;
    this._reqId = reqId;
    this._st = st;
    if (!this._st.drainWaiters) this._st.drainWaiters = new Set();
    this._sendClosed = false;
  }

  send(msg) {
    if (this._sendClosed) throw new Error('send side closed');
    if (this._st.ended) {
      throw this._st.error || new Error('stream ended');
    }
    const sock = this._sock;
    if (!sock || sock.destroyed) throw new Error('connection unavailable: reconnecting');
    const body = msg.$type.encode(msg).finish();
    const f = new Frame({
      frameType: FRAME_STREAM_DATA, streamId: this._streamId,
      requestId: this._reqId, body: Buffer.from(body),
    });
    return sock.write(this._client._encode(f));
  }

  /** send 的背压友好版本：写缓冲满时等 drain，避免生产者无界堆积。 */
  async sendAsync(msg) {
    if (this.send(msg)) return;
    await this.drain();
  }

  /** 等待 socket 写缓冲降到低水位；连接关闭或出错时 reject。 */
  drain() {
    const sock = this._sock;
    if (this._sendClosed) {
      return Promise.reject(new Error('stream closed'));
    }
    if (this._st.ended) {
      return Promise.reject(this._st.error || new Error('stream ended while draining'));
    }
    if (!sock || sock.destroyed) {
      return Promise.reject(new Error('connection unavailable: reconnecting'));
    }
    if (!sock.writableNeedDrain && sock.writableLength === 0) return Promise.resolve();
    const st = this._st;
    return new Promise((resolve, reject) => {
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
        st.drainWaiters.delete(waiter);
      };
      const onDrain = () => waiter.settle(null);
      const onClose = () => waiter.settle(new Error('connection closed while draining'));
      const onError = (e) => waiter.settle(e);
      st.drainWaiters.add(waiter);
      sock.once('drain', onDrain);
      sock.once('close', onClose);
      sock.once('error', onError);
    });
  }

  closeSend() {
    if (this._sendClosed) return;
    this._sendClosed = true;
    const sock = this._sock;
    if (!sock || sock.destroyed) return;
    const f = new Frame({
      frameType: FRAME_STREAM_CLOSE, streamId: this._streamId, requestId: this._reqId,
    });
    sock.write(this._client._encode(f));
  }

  // recv 一条入站消息；流结束时 resolve(null)；错误时 reject。
  recv() {
    if (this._st.queue.length) {
      const entry = this._st.queue.shift();
      this._st.queueBytes -= entry.size;
      return Promise.resolve(entry.msg);
    }
    if (this._st.error) return Promise.reject(this._st.error);
    if (this._st.ended) return Promise.resolve(null);
    return new Promise((resolve, reject) => this._st.waiters.push((msg, err) => {
      if (err) reject(err); else resolve(msg);
    }));
  }

  close() {
    this._sendClosed = true;
    // 单测会用最小 client 桩构造 BidiStream，这里按能力探测避免耦合。
    if (typeof this._client._endStreamTrace === 'function') {
      this._client._endStreamTrace(this._st, new Error('client cancelled: stream closed'));
    }
    _settleDrains(this._st, new Error('stream closed'));
    this._client._streams.delete(this._streamId);
    const sock = this._sock;
    if (!sock || sock.destroyed) return;
    const f = new Frame({
      frameType: FRAME_STREAM_RST, streamId: this._streamId, requestId: this._reqId,
      attachments: { error: 'client cancelled: stream closed' },
    });
    try { sock.write(this._client._encode(f)); } catch (_) {}
  }
}

module.exports = { Client, RpcError, BidiStream };
