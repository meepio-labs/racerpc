'use strict';

// 服务/方法级并发上限，对齐 Java setServiceMaxInflight/setMethodMaxInflight。
// 慢方法只耗尽自己的配额，同进程其他方法仍可正常服务。

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function sleep(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }

function deferred() {
  let resolve;
  const promise = new Promise((r) => { resolve = r; });
  return { promise, resolve };
}

test('node method limit isolates a saturated method', async () => {
  const srv = new Server();
  srv.setMethodMaxInflight(SERVICE_KEY, 'slow', 1);
  const gate = deferred();
  let entered = 0;
  srv.register(SERVICE_KEY, 'slow', async () => {
    entered += 1;
    await gate.promise;
    return EchoResp.create({ message: 'slow' });
  });
  srv.register(SERVICE_KEY, 'fast', async () => EchoResp.create({ message: 'fast' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  try {
    const slowCalls = [];
    for (let i = 0; i < 5; i += 1) {
      const c = new Client([addr.host, addr.port]);
      slowCalls.push(c.call(SERVICE_KEY, 'slow', [EchoReq.create({ message: 'x' })], EchoResp)
        .then(() => ({ ok: true }), (error) => ({ ok: false, code: error.code })));
    }
    for (let i = 0; i < 100 && entered === 0; i += 1) await sleep(10);
    assert.strictEqual(entered, 1, 'slow handler never started');
    await sleep(200);

    const fastClient = new Client([addr.host, addr.port]);
    const fast = await fastClient.call(
      SERVICE_KEY, 'fast', [EchoReq.create({ message: 'f' })], EchoResp);
    assert.strictEqual(fast.message, 'fast');

    gate.resolve();
    const results = await Promise.all(slowCalls);
    const limited = results.filter((r) => !r.ok && r.code === 'LIMIT').length;
    assert.ok(limited >= 4, 'limited=' + limited + ' want >=4');
    assert.strictEqual(srv._methodInflight.get(SERVICE_KEY + '#slow') || 0, 0);
  } finally {
    gate.resolve();
    await srv.stop();
  }
});

test('node service limit is shared by methods of the same service', async () => {
  const srv = new Server();
  srv.setServiceMaxInflight(SERVICE_KEY, 1);
  const gate = deferred();
  let entered = 0;
  srv.register(SERVICE_KEY, 'slow', async () => {
    entered += 1;
    await gate.promise;
    return EchoResp.create({ message: 'slow' });
  });
  srv.register(SERVICE_KEY, 'fast', async () => EchoResp.create({ message: 'fast' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  try {
    const slowCall = new Client([addr.host, addr.port])
      .call(SERVICE_KEY, 'slow', [EchoReq.create({})], EchoResp);
    for (let i = 0; i < 100 && entered === 0; i += 1) await sleep(10);
    assert.strictEqual(entered, 1, 'slow handler never started');

    await assert.rejects(
      new Client([addr.host, addr.port])
        .call(SERVICE_KEY, 'fast', [EchoReq.create({})], EchoResp),
      (error) => error.code === 'LIMIT');

    gate.resolve();
    await slowCall;
    assert.strictEqual(srv._serviceInflight.get(SERVICE_KEY) || 0, 0);
  } finally {
    gate.resolve();
    await srv.stop();
  }
});

test('node rejects invalid inflight limit configuration', () => {
  const srv = new Server();
  assert.throws(() => srv.setServiceMaxInflight(' ', 1), /service limit requires a service key/);
  assert.throws(() => srv.setServiceMaxInflight(SERVICE_KEY, 0), /positive max-inflight/);
  assert.throws(() => srv.setMethodMaxInflight(SERVICE_KEY, '', 1), /method limit requires/);
  assert.throws(() => srv.setMethodMaxInflight(SERVICE_KEY, 'a#b', 1), /method limit requires/);
  assert.throws(() => srv.setMethodMaxInflight(SERVICE_KEY, 'm', -1), /positive max-inflight/);
});
