'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server, recvAsync } = require('../server/server.js');
const { Client } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function deferred() {
  let resolve;
  const promise = new Promise((r) => { resolve = r; });
  return { promise, resolve };
}

async function waitFor(predicate, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not met before timeout');
}

// Provider 不读取时，入站队列只能缓存到上限；溢出只重置该流，同连接 unary 不受影响。
test('node provider bidi receive queue overflow resets only that stream', async () => {
  const srv = new Server();
  assert.throws(() => srv.setBidiRecvQueue(0), /positive integer/);
  srv.setBidiRecvQueue(2);
  const entered = deferred();
  const release = deferred();
  const observed = [];
  srv.registerBidiStream(SERVICE_KEY, 'slowRecv', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      entered.resolve();
      await release.promise;
      while (true) {
        try {
          const msg = await recvAsync(recv);
          if (msg === null) break;
          observed.push(msg.message);
        } catch (e) {
          observed.push(String(e && e.message || e));
          break;
        }
      }
      sender.close();
    },
  });
  srv.register(SERVICE_KEY, 'echo', async () =>
    EchoResp.create({ message: 'echo-ok', from: 'node' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'slowRecv', [], () => EchoResp.create());
    await entered.promise;
    for (let i = 0; i < 20; i++) {
      bs.send(EchoReq.create({ message: 'm' + i }));
    }

    const resp = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'alive' })], EchoResp);
    assert.strictEqual(resp.message, 'echo-ok');

    await assert.rejects(
      bs.recv(),
      (err) => /LIMIT/.test(err.message) && /bidi receive queue full/.test(err.message)
    );

    release.resolve();
    await waitFor(() => observed.length >= 3, 3000);
    assert.deepStrictEqual(observed.slice(0, 2), ['m0', 'm1']);
    assert.match(observed[2], /LIMIT/);
    assert.match(observed[2], /bidi receive queue full/);
    c.close();
  } finally {
    srv.stop();
  }
});

// Consumer 不读取时，入站队列溢出后回 RST，已缓存消息仍可读完，unary 继续可用。
test('node consumer bidi receive queue overflow resets only that stream', async () => {
  const srv = new Server();
  const flooded = deferred();
  srv.registerBidiStream(SERVICE_KEY, 'flood', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      for (let i = 0; i < 20; i++) {
        try {
          sender.send(EchoResp.create({ message: 'm' + i, from: 'node' }));
        } catch (_) {
          break;
        }
      }
      flooded.resolve();
      await new Promise((resolve) => setTimeout(resolve, 200));
    },
  });
  srv.register(SERVICE_KEY, 'echo', async () =>
    EchoResp.create({ message: 'echo-ok', from: 'node' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], { streamRecvQueue: 2 });
    assert.throws(() => c.setStreamRecvQueue(0), /invalid streamRecvQueue/);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'flood', [], () => EchoResp.create());
    await flooded.promise;
    // 等入站方向真正溢出后再读，避免 recv 恰好把队列里的消息取走而推迟溢出。
    await waitFor(() => {
      const st = c._streams.get(bs._streamId);
      return st && st.error;
    }, 3000);

    const first = await bs.recv();
    const second = await bs.recv();
    assert.strictEqual(first.message, 'm0');
    assert.strictEqual(second.message, 'm1');
    await assert.rejects(
      bs.recv(),
      (err) => /LIMIT/.test(err.message) && /bidi receive queue full/.test(err.message)
    );

    const resp = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'alive' })], EchoResp);
    assert.strictEqual(resp.message, 'echo-ok');
    c.close();
  } finally {
    srv.stop();
  }
});

// Consumer 条数没到但累计字节超限时回 RST，已缓存消息仍可读完，unary 继续可用。
test('node consumer bidi receive buffer overflow resets only that stream', async () => {
  const srv = new Server();
  const flooded = deferred();
  const payload = 'x'.repeat(40);
  srv.registerBidiStream(SERVICE_KEY, 'floodBytes', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      for (let i = 0; i < 20; i++) {
        try {
          sender.send(EchoResp.create({ message: payload, from: 'node' }));
        } catch (_) {
          break;
        }
      }
      flooded.resolve();
      await new Promise((resolve) => setTimeout(resolve, 200));
    },
  });
  srv.register(SERVICE_KEY, 'echo', async () =>
    EchoResp.create({ message: 'echo-ok', from: 'node' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    // 默认 64 条上限不动，只把字节预算收到约两个报文。
    const c = new Client([addr.host, addr.port], { streamRecvBufferBytes: 120 });
    assert.throws(() => c.setStreamRecvBufferBytes(0), /invalid streamRecvBufferBytes/);
    assert.throws(() => c.setStreamRecvBufferBytes(-1), /invalid streamRecvBufferBytes/);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'floodBytes', [], () => EchoResp.create());
    await flooded.promise;
    await waitFor(() => {
      const st = c._streams.get(bs._streamId);
      return st && st.error;
    }, 3000);

    const first = await bs.recv();
    const second = await bs.recv();
    assert.strictEqual(first.message, payload);
    assert.strictEqual(second.message, payload);
    await assert.rejects(
      bs.recv(),
      (err) => /LIMIT/.test(err.message) && /bidi receive buffer full/.test(err.message)
    );

    const resp = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'alive' })], EchoResp);
    assert.strictEqual(resp.message, 'echo-ok');
    c.close();
  } finally {
    srv.stop();
  }
});

// 条数上限没到但累计字节超限时，同样只重置该流，同连接 unary 不受影响。
test('node provider bidi receive buffer overflow resets only that stream', async () => {
  const srv = new Server();
  assert.throws(() => srv.setBidiRecvBufferBytes(0), /positive integer/);
  assert.throws(() => srv.setBidiRecvBufferBytes(-1), /positive integer/);
  // 默认 64 条上限不动，只把字节预算收到约两个报文。
  srv.setBidiRecvBufferBytes(120);
  const entered = deferred();
  const release = deferred();
  const observed = [];
  srv.registerBidiStream(SERVICE_KEY, 'slowRecvBytes', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      entered.resolve();
      await release.promise;
      while (true) {
        try {
          const msg = await recvAsync(recv);
          if (msg === null) break;
          observed.push(msg.message);
        } catch (e) {
          observed.push(String(e && e.message || e));
          break;
        }
      }
      sender.close();
    },
  });
  srv.register(SERVICE_KEY, 'echo', async () =>
    EchoResp.create({ message: 'echo-ok', from: 'node' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'slowRecvBytes', [],
      () => EchoResp.create());
    await entered.promise;
    const payload = 'x'.repeat(40);
    for (let i = 0; i < 20; i++) {
      bs.send(EchoReq.create({ message: payload }));
    }

    const resp = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'alive' })], EchoResp);
    assert.strictEqual(resp.message, 'echo-ok');

    await assert.rejects(
      bs.recv(),
      (err) => /LIMIT/.test(err.message) && /bidi receive buffer full/.test(err.message)
    );

    release.resolve();
    await waitFor(
      () => observed.some((v) => /bidi receive buffer full/.test(v)), 3000);
    c.close();
  } finally {
    srv.stop();
  }
});
