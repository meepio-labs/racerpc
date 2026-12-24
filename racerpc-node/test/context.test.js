'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server, recvAsync } = require('../server/server.js');
const { Client } = require('../client/client.js');
const ctx = require('../context/context.js');

const SERVICE_KEY = 'default/demo.ContextService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

test('node unary propagates trace context to handler', async (t) => {
  const srv = new Server();
  let seen = null;
  srv.register(SERVICE_KEY, 'echo', async (pt, pb, callContext) => {
    // 第三个参数是本次调用的 CallContext
    seen = callContext;
    // 深层异步代码也能通过 AsyncLocalStorage 读回同一份上下文
    await new Promise((resolve) => setImmediate(resolve));
    assert.strictEqual(ctx.current().traceId, 'trace-1');
    return EchoResp.create({ message: 'ok', from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => { if (!srv._stopped) srv.stop(); });

  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  t.after(() => c.close());
  const context = new ctx.CallContext({
    traceId: 'trace-1', spanId: 'span-1', grayTag: 'gray-a', tenantId: 'tenant-9',
    metadata: { bizChannel: 'app' },
  });
  const resp = await c.call(SERVICE_KEY, 'echo',
    [EchoReq.create({ message: 'hi' })], EchoResp, { context });
  assert.strictEqual(resp.message, 'ok');
  assert.strictEqual(seen.traceId, 'trace-1');
  assert.strictEqual(seen.spanId, 'span-1');
  assert.strictEqual(seen.grayTag, 'gray-a');
  assert.strictEqual(seen.tenantId, 'tenant-9');
  assert.strictEqual(seen.metadata.bizChannel, 'app');
  assert.strictEqual(seen.serviceKey, SERVICE_KEY);
  assert.strictEqual(seen.methodName, 'echo');
});

test('node authenticated principal overrides claimed caller', async (t) => {
  const srv = new Server();
  let seen = null;
  srv.register(SERVICE_KEY, 'echo', async (pt, pb, callContext) => {
    seen = callContext;
    return EchoResp.create({ message: 'ok' });
  });
  srv.setAuthenticator((req) => (req.token === 'token-a' ? 'alice' : ''));
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => { if (!srv._stopped) srv.stop(); });

  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port],
    { metadata: { authToken: 'token-a', caller: 'mallory' } });
  t.after(() => c.close());
  await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp);
  assert.strictEqual(seen.caller, 'alice');
});

test('node stream handler receives call context', async (t) => {
  const srv = new Server();
  let seen = null;
  srv.registerStream(SERVICE_KEY, 'stream', async (pt, pb, sender, callContext) => {
    seen = callContext;
    sender.send(EchoResp.create({ message: 's-1', from: 'node-stream' }));
    sender.close();
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => { if (!srv._stopped) srv.stop(); });

  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  t.after(() => c.close());
  const bs = await c.invokeBidiStream(SERVICE_KEY, 'stream', [],
    () => EchoResp.create(), { metadata: { traceId: 'stream-trace' } });
  // server-streaming 走 STREAM_OPEN/DATA/CLOSE，Node 消费端复用 BidiStream 读帧
  const msg = await bs.recv();
  assert.strictEqual(msg.message, 's-1');
  const tail = await bs.recv();
  assert.strictEqual(tail, null);
  assert.strictEqual(seen.traceId, 'stream-trace');
  assert.strictEqual(seen.serviceKey, SERVICE_KEY);
  assert.strictEqual(seen.methodName, 'stream');
});

test('node bidi handler receives call context', async (t) => {
  const srv = new Server();
  let seen = null;
  srv.registerBidiStream(SERVICE_KEY, 'bidi', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender, callContext) => {
      seen = callContext;
      const msg = await recvAsync(recv);
      sender.send(EchoResp.create({ message: msg.message + '-echo' }));
      sender.close();
    },
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => { if (!srv._stopped) srv.stop(); });

  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  t.after(() => c.close());
  const bs = await c.invokeBidiStream(SERVICE_KEY, 'bidi', [],
    () => EchoResp.create(), { metadata: { tenantId: 'tenant-bidi', grayTag: 'gray-b' } });
  bs.send(EchoReq.create({ message: 'm1' }));
  const resp = await bs.recv();
  assert.strictEqual(resp.message, 'm1-echo');
  assert.strictEqual(seen.tenantId, 'tenant-bidi');
  assert.strictEqual(seen.grayTag, 'gray-b');
});
