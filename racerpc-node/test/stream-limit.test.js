'use strict';

// 流式请求同样占用服务/方法配额与全局 inflight：
// 长流只耗自己的配额，同进程 unary 快接口仍可服务，流结束立即归还。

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

function openStream(client) {
  return client.invokeBidiStream(SERVICE_KEY, 'ss',
    [EchoReq.create({ message: 's' })], () => EchoResp.create());
}

function gatedStreamServer(gate, state) {
  return async (paramTypes, paramBytes, sender) => {
    state.entered += 1;
    await gate.promise;
    sender.send(EchoResp.create({ message: 'stream-done' }));
    sender.close();
  };
}

test('node stream method limit isolates a saturated stream', async () => {
  const srv = new Server();
  srv.setMethodMaxInflight(SERVICE_KEY, 'ss', 1);
  const gate = deferred();
  const state = { entered: 0 };
  srv.registerStream(SERVICE_KEY, 'ss', gatedStreamServer(gate, state));
  srv.register(SERVICE_KEY, 'fast', async () => EchoResp.create({ message: 'fast' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    const first = await openStream(c);
    for (let i = 0; i < 100 && state.entered === 0; i += 1) await sleep(10);
    assert.strictEqual(state.entered, 1, 'stream handler never started');

    const second = await openStream(c);
    await assert.rejects(second.recv(), /LIMIT|server busy/);

    const fast = await c.call(
      SERVICE_KEY, 'fast', [EchoReq.create({ message: 'f' })], EchoResp);
    assert.strictEqual(fast.message, 'fast');

    gate.resolve();
    assert.strictEqual((await first.recv()).message, 'stream-done');
    assert.strictEqual(await first.recv(), null);
    assert.strictEqual(srv._methodInflight.get(SERVICE_KEY + '#ss') || 0, 0);
  } finally {
    gate.resolve();
    c.close();
    srv.stop();
  }
});

test('node stream counts toward the global inflight cap', async () => {
  const srv = new Server();
  srv.setMaxInflight(1);
  const gate = deferred();
  const state = { entered: 0 };
  srv.registerStream(SERVICE_KEY, 'ss', gatedStreamServer(gate, state));
  srv.register(SERVICE_KEY, 'fast', async () => EchoResp.create({ message: 'fast' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    const stream = await openStream(c);
    for (let i = 0; i < 100 && state.entered === 0; i += 1) await sleep(10);
    assert.strictEqual(state.entered, 1, 'stream handler never started');
    assert.strictEqual(srv._inflight, 1);

    await assert.rejects(c.call(
      SERVICE_KEY, 'fast', [EchoReq.create({ message: 'f' })], EchoResp),
    (error) => error.code === 'LIMIT');

    gate.resolve();
    assert.strictEqual((await stream.recv()).message, 'stream-done');
    assert.strictEqual(await stream.recv(), null);
    for (let i = 0; i < 100 && srv._inflight !== 0; i += 1) await sleep(10);
    assert.strictEqual(srv._inflight, 0);

    const fast = await c.call(
      SERVICE_KEY, 'fast', [EchoReq.create({ message: 'f' })], EchoResp);
    assert.strictEqual(fast.message, 'fast');
  } finally {
    gate.resolve();
    c.close();
    srv.stop();
  }
});
