'use strict';

// Unary + streaming RPC 服务端，与 Java native / Go / Python server 互通。

const net = require('node:net');
const tls = require('node:tls');

const { Frame, encode, decode, FRAME_REQUEST, FRAME_RESPONSE,
  FRAME_HEARTBEAT_PING, FRAME_HEARTBEAT_PONG,
  FRAME_STREAM_OPEN, FRAME_STREAM_DATA, FRAME_STREAM_CLOSE, FRAME_STREAM_RST,
  SERIALIZE_PROTOBUF, SERIALIZE_HESSIAN2, SERIALIZE_JSON,
  ShortReadError, MagicMismatchError, UnsupportedHeaderError } = require('../frame/frame.js');
const wire = require('../wire/wire.js');
const metrics = require('../metrics/metrics.js');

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

class Server {
  constructor(opts) {
    opts = opts || {};
    // Native listener TLS options (cert, key, ca, requestCert, rejectUnauthorized).
    this._tlsOptions = opts.tls || null;
    this._handlers = new Map();          // serviceKey#methodName -> unary handler
    this._streamHandlers = new Map();    // serviceKey#methodName -> server-streaming handler
    this._bidiHandlers = new Map();      // serviceKey#methodName -> {newMsg, handle}
    this._rateLimiter = null;
    this._ln = null;
    this._actualAddr = null;
    // 结构化日志（批次 6⑩）：默认 no-op 静默，setLogger(fn) 注入 fn(level, msg, fields)。
    this._log = () => {};
    // 背压与优雅停机
    this._maxInflight = 0;               // <=0 不限
    this._inflight = 0;
    this._draining = false;
    this._drainWaiters = [];             // inflight 归零时的等待回调
    this._stopped = false;
    this._conns = new Set();             // 活跃 client 连接
    this._maxConnections = 10000;        // 入站连接上限，<=0 不限
    this._admitted = new Set();          // 已占位的原始连接（含 TLS 握手中的连接）
  }

  register(serviceKey, methodName, handler) {
    this._handlers.set(serviceKey + '#' + methodName, handler);
  }

  // server-streaming: handler(paramTypes, paramBytes, sender) -> Promise
  registerStream(serviceKey, methodName, handler) {
    this._streamHandlers.set(serviceKey + '#' + methodName, handler);
  }

  // bidi/client-streaming: opts = { newMsg: () => Type, handle: async (recv, sender) => {} }
  registerBidiStream(serviceKey, methodName, opts) {
    this._bidiHandlers.set(serviceKey + '#' + methodName, opts);
  }

  setRateLimiter(fn) { this._rateLimiter = fn; }

  setMaxInflight(n) { this._maxInflight = n; }

  setMaxConnections(n) { this._maxConnections = n; }

  // 注入结构化 logger：fn(level, msg, fields)。默认 no-op（对齐 Go io.Discard）。
  setLogger(fn) { this._log = fn; }

  inflight() { return this._inflight; }

  isDraining() { return this._draining; }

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

  /** 优雅停机：markDraining 拒新请求 → 等 inflight 归零或超时 → 关 listener。返回是否归零。 */
  async shutdown(timeoutMs = 10000) {
    this._draining = true;
    this._log('info', 'rpc shutdown: draining started',
      { addr: this._actualAddr, inflight: this._inflight });
    const drained = await this._waitInflight(timeoutMs);
    this.stop();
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
      this._ln.listen(addr.port, addr.host, () => {
        const actual = this._ln.address();
        this._actualAddr = { host: actual.address, port: actual.port };
        this._log('info', 'rpc listening', { addr: this._actualAddr });
        resolve(this._actualAddr);
      });
    });
  }

  actualAddr() { return this._actualAddr; }

  stop() {
    if (this._ln) this._ln.close(() => {});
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
        this._dispatch(sock, result.frame, bidiStreams);
      }
    });
    sock.on('error', (e) => {
      this._log('warn', 'rpc conn read error',
        { addr: _peerAddr(sock), err: String(e && e.message || e) });
    });
  }

  _dispatch(sock, f, bidiStreams) {
    if (f.frameType === FRAME_HEARTBEAT_PING) {
      sock.write(encode(new Frame({ frameType: FRAME_HEARTBEAT_PONG, requestId: f.requestId })));
      return;
    }
    if (f.frameType === FRAME_REQUEST) { this._handleUnary(sock, f); return; }
    if (f.frameType === FRAME_STREAM_OPEN) { this._handleStreamOpen(sock, f, bidiStreams); return; }
    if (f.frameType === FRAME_STREAM_DATA) { this._deliverBidiData(f, bidiStreams); return; }
    if (f.frameType === FRAME_STREAM_CLOSE) { this._closeBidiRecv(f, bidiStreams); return; }
  }

  async _handleUnary(sock, f) {
    const start = Date.now();
    metrics.serverRequestStart();
    let result = 'error';
    let svc = 'unknown';
    let mth = 'unknown';
    let acquired = false;
    // 序列化校验：SDK 只实现 protobuf wire，按 protobuf 解析 HESSIAN2/JSON 字节
    // 会得到与真实原因无关的解析报错，因此在解析 body 之前直接回 SERIALIZE。
    if (f.serializeType !== SERIALIZE_PROTOBUF) {
      this._log('warn', 'rpc reject: unsupported serializeType',
        { requestId: String(f.requestId), serializeType: f.serializeType });
      const body = wire.buildErrorResponse('SERIALIZE',
        'provider does not accept ' + _serializeTypeName(f.serializeType));
      const resp = new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId, body });
      try { sock.write(encode(resp)); } catch (_) {}
      metrics.serverRequestDone(svc, mth, result, start);
      metrics.serverRequestEnd();
      return;
    }
    // 摘流中：立即拒新请求，回 NETWORK
    if (this._draining) {
      this._log('warn', 'rpc reject: draining', { requestId: String(f.requestId) });
      const body = wire.buildErrorResponse('NETWORK', 'server draining');
      const resp = new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId, body });
      try { sock.write(encode(resp)); } catch (_) {}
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
      try { sock.write(encode(resp)); } catch (_) {}
      metrics.serverRequestDone(svc, mth, result, start);
      metrics.serverRequestEnd();
      return;
    }
    acquired = true;
    const parsed = wire.parseRequest(f.body);
    svc = parsed.serviceKey;
    mth = parsed.methodName;
    const key = parsed.serviceKey + '#' + parsed.methodName;
    let body;
    try {
      result = 'success';
      if (this._rateLimiter && !this._rateLimiter(parsed.serviceKey)) {
        metrics.ratelimitDecision(parsed.serviceKey, 'limit');
        result = 'error';
        body = wire.buildErrorResponse('LIMIT', 'rate limit exceeded for ' + parsed.serviceKey);
      } else {
        if (this._rateLimiter) metrics.ratelimitDecision(parsed.serviceKey, 'allow');
        const h = this._handlers.get(key);
        if (!h) {
          result = 'error';
          body = wire.buildErrorResponse('BAD_REQUEST',
            'no method ' + parsed.methodName + ' on ' + parsed.serviceKey);
        } else {
          try {
            const value = await h(parsed.paramTypes, parsed.paramBytes);
            body = wire.buildResponse(value);
          } catch (e) {
            result = 'error';
            this._log('warn', 'rpc handler panic',
              { requestId: String(f.requestId), panic: String(e && e.message || e) });
            body = wire.buildErrorResponse('UNKNOWN', String(e && e.message || e));
          }
        }
      }
    } finally {
      metrics.serverRequestDone(svc, mth, result, start);
      metrics.serverRequestEnd();
      if (acquired) this._releaseInflight();
    }
    const resp = new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId, body });
    try { sock.write(encode(resp)); } catch (_) {}
  }

  _handleStreamOpen(sock, f, bidiStreams) {
    if (f.serializeType !== SERIALIZE_PROTOBUF) {
      this._log('warn', 'rpc reject: unsupported serializeType',
        { requestId: String(f.requestId), streamId: f.streamId, serializeType: f.serializeType });
      this._sendRst(sock, f,
        'SERIALIZE: provider does not accept ' + _serializeTypeName(f.serializeType));
      return;
    }
    let parsed;
    try { parsed = wire.parseRequest(f.body); }
    catch (e) { this._sendRst(sock, f, 'parse: ' + e.message); return; }
    const key = parsed.serviceKey + '#' + parsed.methodName;
    if (this._rateLimiter && !this._rateLimiter(parsed.serviceKey)) {
      this._sendRst(sock, f, 'LIMIT: rate limited'); return;
    }
    const bidiOpts = this._bidiHandlers.get(key);
    if (bidiOpts) {
      const recv = { newMsg: bidiOpts.newMsg, queue: [], waiters: [], closed: false };
      bidiStreams.set(Number(f.streamId), recv);
      const sender = this._makeSender(sock, f);
      Promise.resolve()
        .then(() => bidiOpts.handle(recv, sender))
        .catch((e) => { this._sendRst(sock, f, String(e && e.message || e)); })
        .finally(() => {
          bidiStreams.delete(Number(f.streamId));
          recv.closed = true;
          while (recv.waiters.length) recv.waiters.shift()(null);
        });
      return;
    }
    const streamH = this._streamHandlers.get(key);
    if (streamH) {
      const sender = this._makeSender(sock, f);
      Promise.resolve()
        .then(() => streamH(parsed.paramTypes, parsed.paramBytes, sender))
        .catch((e) => { this._sendRst(sock, f, String(e && e.message || e)); });
      return;
    }
    this._sendRst(sock, f, 'BAD_REQUEST: no method ' + parsed.methodName);
  }

  _deliverBidiData(f, bidiStreams) {
    const recv = bidiStreams.get(Number(f.streamId));
    if (!recv || !recv.newMsg) return;
    let msg;
    try { msg = recv.newMsg().$type.decode(f.body); } catch (_) { return; }
    if (recv.waiters.length) recv.waiters.shift()(msg);
    else recv.queue.push(msg);
  }

  _closeBidiRecv(f, bidiStreams) {
    const recv = bidiStreams.get(Number(f.streamId));
    if (!recv) return;
    recv.closed = true;
    while (recv.waiters.length) recv.waiters.shift()(null);
  }

  _makeSender(sock, f) {
    let seq = 0;
    return {
      send(msg) {
        seq++;
        const body = msg.$type.encode(msg).finish();
        const fr = new Frame({
          frameType: FRAME_STREAM_DATA, streamId: f.streamId,
          requestId: f.requestId, sequence: seq, body: Buffer.from(body),
        });
        try { sock.write(encode(fr)); } catch (_) {}
      },
      close() {
        const fr = new Frame({
          frameType: FRAME_STREAM_CLOSE, streamId: f.streamId, requestId: f.requestId,
        });
        try { sock.write(encode(fr)); } catch (_) {}
      },
      error(msg) {
        const fr = new Frame({
          frameType: FRAME_STREAM_RST, streamId: f.streamId, requestId: f.requestId,
          attachments: { error: String(msg) },
        });
        try { sock.write(encode(fr)); } catch (_) {}
      },
    };
  }

  _sendRst(sock, f, msg) {
    const fr = new Frame({
      frameType: FRAME_STREAM_RST, streamId: f.streamId, requestId: f.requestId,
      attachments: { error: msg },
    });
    try { sock.write(encode(fr)); } catch (_) {}
  }
}

// recv 的异步取消息：返回 Promise，resolve 一条 msg 或 null（EOF）。
function recvAsync(recv) {
  if (recv.queue.length) return Promise.resolve(recv.queue.shift());
  if (recv.closed) return Promise.resolve(null);
  return new Promise((resolve) => recv.waiters.push(resolve));
}

module.exports = { Server, recvAsync };
