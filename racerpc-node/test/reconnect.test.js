'use strict';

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

test('auto reconnect is enabled by default after server disconnectAll', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes) => {
    const req = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: req.message, from: 'node-reconnect' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], {
      reconnectInitialMs: 20,
      reconnectMaxMs: 200,
    });
    const r0 = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'hi' })], EchoResp);
    assert.strictEqual(r0.from, 'node-reconnect');

    // 强制断开所有 client 连接
    srv.disconnectAll();

    // 轮询等待重连恢复：最多 3s
    const deadline = Date.now() + 3000;
    let lastErr = null;
    while (Date.now() < deadline) {
      try {
        const r = await c.call(SERVICE_KEY, 'echo',
          [EchoReq.create({ message: 'again' })], EchoResp);
        if (r.from === 'node-reconnect') {
          c.close();
          return;
        }
      } catch (e) {
        lastErr = e;
      }
      await new Promise((res) => setTimeout(res, 50));
    }
    c.close();
    assert.fail('reconnect did not recover within 3s, lastErr=' + lastErr);
  } finally {
    srv.stop();
  }
});

test('auto reconnect can be disabled explicitly', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ from: 'node-reconnect' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], {
      autoReconnect: false,
      callTimeoutMs: 300,
      reconnectInitialMs: 20,
      reconnectMaxMs: 100,
    });
    try {
      await c.call(SERVICE_KEY, 'echo', [EchoReq.create()], EchoResp);
      srv.disconnectAll();
      const deadline = Date.now() + 1000;
      let lastErr = null;
      while (Date.now() < deadline) {
        try {
          await c.call(SERVICE_KEY, 'echo', [EchoReq.create()], EchoResp);
        } catch (e) {
          lastErr = e;
          assert.strictEqual(c.isReconnecting(), false);
          assert.strictEqual(e.code, 'NETWORK');
          return;
        }
        await new Promise((res) => setTimeout(res, 20));
      }
      assert.fail('connection loss was not observed after reconnect was disabled: ' + lastErr);
    } finally {
      c.close();
    }
  } finally {
    await srv.stop();
  }
});

test('close does not trigger reconnect', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ message: 'x' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], {
      autoReconnect: true, reconnectInitialMs: 20, reconnectMaxMs: 100,
    });
    c.close();
    assert.strictEqual(c.isReconnecting(), false);
  } finally {
    srv.stop();
  }
});
