'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client, RpcError } = require('../client/client.js');
const { FrameTooLargeError } = require('../frame/frame.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function deferred() {
  let resolve;
  const promise = new Promise((r) => { resolve = r; });
  return { promise, resolve };
}

test('node unary encode failure releases pending slot', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ message: 'echo-ok', from: 'node' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    c.setMaxPending(1);
    await assert.rejects(
      c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'too-big' })], EchoResp,
        { metadata: { blob: 'x'.repeat(70000) } }),
      (err) => err instanceof FrameTooLargeError && err.field === 'attachLength'
    );
    assert.strictEqual(c._pending.size, 0, 'encode failure leaked pending slot');

    const resp = await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'after' })], EchoResp);
    assert.strictEqual(resp.message, 'echo-ok');
    c.close();
  } finally {
    srv.stop();
  }
});

test('node stream encode failure releases stream registry', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ message: 'echo-ok', from: 'node' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    c.setMaxPending(1);
    await assert.rejects(
      c.invokeBidiStream(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'too-big' })],
        () => EchoResp.create(), { metadata: { blob: 'x'.repeat(70000) } }),
      (err) => err instanceof FrameTooLargeError && err.field === 'attachLength'
    );
    assert.strictEqual(c._streams.size, 0, 'encode failure leaked stream registration');

    const resp = await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'after' })], EchoResp);
    assert.strictEqual(resp.message, 'echo-ok');
    c.close();
  } finally {
    srv.stop();
  }
});

// 单连接在途上限：占满一个名额后，第二个 unary 调用立即返回 LIMIT，
// 名额释放后恢复正常。对应 Java setConnectionLimits(..., pendingPerConnection)。
test('node client rejects unary over pending limit', async () => {
  const entered = deferred();
  const release = deferred();
  const srv = new Server();
  srv.register(SERVICE_KEY, 'blocking', async () => {
    entered.resolve();
    await release.promise;
    return EchoResp.create({ message: 'done', from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    c.setMaxPending(1);
    const first = c.call(SERVICE_KEY, 'blocking', [EchoReq.create({ message: 'first' })], EchoResp);
    await entered.promise;

    const start = Date.now();
    await assert.rejects(
      c.call(SERVICE_KEY, 'blocking', [EchoReq.create({ message: 'second' })], EchoResp),
      (err) => err instanceof RpcError && err.code === 'LIMIT'
    );
    assert.ok(Date.now() - start < 300, 'over-limit call should fail fast');

    release.resolve();
    const firstResp = await first;
    assert.strictEqual(firstResp.message, 'done');

    const third = await c.call(SERVICE_KEY, 'blocking', [EchoReq.create({ message: 'third' })], EchoResp);
    assert.strictEqual(third.message, 'done');
    c.close();
  } finally {
    srv.stop();
  }
});

// 进行中的流与 unary 共享同一配额：流未结束时 unary 立即返回 LIMIT。
test('node active stream occupies pending slot', async () => {
  const entered = deferred();
  const release = deferred();
  const srv = new Server();
  srv.registerBidiStream(SERVICE_KEY, 'blocked', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      entered.resolve();
      await release.promise;
      sender.send(EchoResp.create({ message: 'one', from: 'node' }));
      sender.close();
    },
  });
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ message: 'echo-ok', from: 'node' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    c.setMaxPending(1);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'blocked', [], () => EchoResp.create());
    await entered.promise;

    await assert.rejects(
      c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'u' })], EchoResp),
      (err) => err instanceof RpcError && err.code === 'LIMIT'
    );

    release.resolve();
    const msg = await bs.recv();
    assert.strictEqual(msg.message, 'one');
    assert.strictEqual(await bs.recv(), null);
    bs.close();

    const resp = await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'after' })], EchoResp);
    assert.strictEqual(resp.message, 'echo-ok');
    c.close();
  } finally {
    srv.stop();
  }
});
