'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');
const {
  Frame, encode, decode, FRAME_REQUEST, FRAME_RESPONSE, SERIALIZE_PROTOBUF,
} = require('../frame/frame.js');
const wire = require('../wire/wire.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function sleep(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }

async function waitFor(predicate, timeoutMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return true;
    await sleep(10);
  }
  return predicate();
}

test('node provider backpressure defaults match other SDKs', () => {
  const srv = new Server();
  assert.strictEqual(srv._maxInflight, 1024);
  assert.strictEqual(srv._handlerTimeoutMs, 10000);
  srv.setHandlerTimeout(250);
  assert.strictEqual(srv._handlerTimeoutMs, 250);
  srv.setHandlerTimeout(0);
  assert.strictEqual(srv._handlerTimeoutMs, 0);
  assert.throws(() => srv.setHandlerTimeout(1.5), /invalid handler timeout/);
  assert.throws(() => srv.setHandlerTimeout(2147483648), /invalid handler timeout/);
});

// inflight semaphore：maxInflight=2，第 3 次 acquire 失败；release 后恢复。
test('node inflight semaphore', () => {
  const srv = new Server();
  srv.setMaxInflight(2);
  assert.ok(srv._acquireInflight());
  assert.ok(srv._acquireInflight());
  assert.ok(!srv._acquireInflight());
  assert.strictEqual(srv.inflight(), 2);
  srv._releaseInflight();
  assert.strictEqual(srv.inflight(), 1);
  assert.ok(srv._acquireInflight());
  srv._releaseInflight();
  srv._releaseInflight();
  assert.strictEqual(srv.inflight(), 0);
});

// draining 时 acquire 失败。
test('node draining rejects acquire', () => {
  const srv = new Server();
  srv.setMaxInflight(10);
  srv._draining = true;
  assert.ok(!srv._acquireInflight());
  assert.ok(srv.isDraining());
});

// 优雅停机：Shutdown 后新请求失败。
test('node graceful shutdown rejects new', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async (pt, pb) => {
    const req = EchoReq.decode(pb[0]);
    return EchoResp.create({ message: req.message, from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const r1 = await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp);
    assert.strictEqual(r1.message, 'hi');
    const drained = await srv.shutdown(2000);
    assert.ok(drained);
    await assert.rejects(
      c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'after' })], EchoResp));
    c.close();
  } finally {
    if (!srv._stopped) srv.stop();
  }
});

// Shutdown 等在途归零：有在途时阻塞，完成后归零返回。
test('node shutdown waits inflight', async () => {
  const srv = new Server();
  let proceed;
  const gate = new Promise((r) => { proceed = r; });
  let started = false;
  srv.register(SERVICE_KEY, 'echo', async (pt, pb) => {
    started = true;
    await gate;
    return EchoResp.create({ message: 'done' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  const inflightP = c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'x' })], EchoResp)
    .catch(() => {});
  // 等 handler 进入（占 inflight）
  await new Promise((r) => setTimeout(r, 50));
  assert.strictEqual(srv.inflight(), 1);

  const shutdownP = srv.shutdown(3000);
  // 200ms 内 shutdown 不应 resolve
  const settled = await Promise.race([
    shutdownP.then(() => true),
    new Promise((r) => setTimeout(() => r(false), 200)),
  ]);
  assert.strictEqual(settled, false, 'shutdown resolved before drain');
  proceed();
  const drained = await shutdownP;
  assert.ok(drained);
  await inflightP;
  c.close();
});

// 畸形请求必须在 unary 请求的 finally 内结束指标并释放 inflight，同时返回 BAD_REQUEST。
test('node malformed unary request releases inflight', async () => {
  const srv = new Server();
  const logs = [];
  const writes = [];
  srv.setLogger((level, msg, fields) => logs.push({ level, msg, fields }));
  const request = new Frame({
    frameType: FRAME_REQUEST,
    serializeType: SERIALIZE_PROTOBUF,
    requestId: 77,
    body: Buffer.from([0x80]),
  });

  await srv._handleUnary({ write: (bytes) => writes.push(bytes) }, request);

  assert.strictEqual(srv.inflight(), 0);
  assert.strictEqual(writes.length, 1);
  const response = decode(writes[0]).frame;
  assert.strictEqual(response.frameType, FRAME_RESPONSE);
  assert.strictEqual(response.requestId, 77n);
  const body = wire.parseResponse(response.body);
  assert.strictEqual(body.hasError, true);
  assert.strictEqual(body.errorCode, 'BAD_REQUEST');
  const rejectLogs = logs.filter((entry) => entry.msg === 'rpc reject: malformed request');
  assert.strictEqual(rejectLogs.length, 1);
});

// handler 超时后先回 TIMEOUT；同连接后续请求仍可并发执行，不必等待慢 handler 结束。
test('node handler timeout does not block next request on same connection', async () => {
  const srv = new Server();
  const logs = [];
  srv.setLogger((level, msg, fields) => logs.push({ level, msg, fields }));
  srv.setHandlerTimeout(80);
  let releaseSlow;
  let slowFinished = false;
  const slowGate = new Promise((resolve) => { releaseSlow = resolve; });
  srv.register(SERVICE_KEY, 'echo', async (pt, pb) => {
    const req = EchoReq.decode(pb[0]);
    if (req.message === 'slow') {
      await slowGate;
      slowFinished = true;
    }
    return EchoResp.create({ message: req.message, from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    const timeoutErr = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'slow' })], EchoResp).then(() => null, (e) => e);
    assert.ok(timeoutErr, 'slow call unexpectedly succeeded');
    assert.strictEqual(timeoutErr.code, 'TIMEOUT');

    const fast = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'fast' })], EchoResp);
    assert.strictEqual(fast.message, 'fast');
    assert.strictEqual(slowFinished, false, 'next request waited for timed-out handler');
    const timeoutLogs = logs.filter((entry) => entry.msg === 'rpc handler timeout');
    assert.strictEqual(timeoutLogs.length, 1, 'handler timeout should be logged once');
    assert.strictEqual(timeoutLogs[0].fields.service, SERVICE_KEY);
    assert.strictEqual(timeoutLogs[0].fields.method, 'echo');
    assert.strictEqual(timeoutLogs[0].fields.timeout, 80);
  } finally {
    releaseSlow();
    c.close();
    await waitFor(() => srv.inflight() === 0);
    await srv.stop();
  }
});

// 超时只结束响应等待，不释放工作槽；handler 真正结束后 inflight 才归零。
test('node timed-out handler keeps inflight until it settles', async () => {
  const srv = new Server();
  srv.setHandlerTimeout(50);
  let releaseHandler;
  let markStarted;
  const handlerStarted = new Promise((resolve) => { markStarted = resolve; });
  const handlerGate = new Promise((resolve) => { releaseHandler = resolve; });
  srv.register(SERVICE_KEY, 'echo', async () => {
    markStarted();
    await handlerGate;
    return EchoResp.create({ message: 'late' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    const callP = c.call(SERVICE_KEY, 'echo', [EchoReq.create()], EchoResp)
      .then(() => null, (e) => e);
    await handlerStarted;
    const timeoutErr = await callP;
    assert.ok(timeoutErr, 'slow call unexpectedly succeeded');
    assert.strictEqual(timeoutErr.code, 'TIMEOUT');
    assert.strictEqual(srv.inflight(), 1, 'timed-out handler should still occupy inflight');

    releaseHandler();
    assert.ok(await waitFor(() => srv.inflight() === 0),
      'inflight did not return to zero after handler settled');
  } finally {
    releaseHandler();
    c.close();
    await srv.stop();
  }
});
