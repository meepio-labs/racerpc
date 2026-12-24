'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');
const { RpcError } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.AuthService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

// 带静态 token 认证的服务端；calls 用于断言被拒绝的请求没进业务。
async function startAuthServer(t, policy) {
  const srv = new Server();
  const state = { calls: 0 };
  srv.register(SERVICE_KEY, 'echo', async (pt, pb) => {
    state.calls += 1;
    const req = EchoReq.decode(pb[0]);
    return EchoResp.create({ message: req.message, from: 'node' });
  });
  srv.setAuthenticator((req) => {
    if (req.token === 'token-a') return 'alice';
    throw new Error(req.token ? 'invalid authToken' : 'missing authToken');
  });
  if (policy) srv.setAccessPolicy(policy);
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => { if (!srv._stopped) srv.stop(); });
  return { srv, state };
}

function newClient(srv, metadata) {
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port], metadata ? { metadata } : {});
  return c;
}

function callEcho(c, message) {
  return c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message })], EchoResp);
}

test('node auth rejects missing token', async (t) => {
  const { srv, state } = await startAuthServer(t);
  const c = newClient(srv);
  try {
    await assert.rejects(callEcho(c, 'hi'), (e) => {
      assert.ok(e instanceof RpcError);
      assert.strictEqual(e.code, 'UNAUTHORIZED');
      return true;
    });
    assert.strictEqual(state.calls, 0);
  } finally {
    c.close();
  }
});

test('node auth rejects invalid token', async (t) => {
  const { srv } = await startAuthServer(t);
  const c = newClient(srv, { authToken: 'bad-token' });
  try {
    await assert.rejects(callEcho(c, 'hi'), (e) => {
      assert.ok(e instanceof RpcError);
      assert.strictEqual(e.code, 'UNAUTHORIZED');
      return true;
    });
  } finally {
    c.close();
  }
});

test('node auth forbids method outside policy', async (t) => {
  const { srv, state } = await startAuthServer(t,
    (principal, req) => principal === 'alice' && req.serviceKey !== SERVICE_KEY);
  const c = newClient(srv, { authToken: 'token-a' });
  try {
    await assert.rejects(callEcho(c, 'hi'), (e) => {
      assert.ok(e instanceof RpcError);
      assert.strictEqual(e.code, 'FORBIDDEN');
      return true;
    });
    assert.strictEqual(state.calls, 0);
  } finally {
    c.close();
  }
});

// 客户端 metadata 不允许覆盖框架写入的 serviceKey/methodName 路由键。
test('node auth allows call and protects route keys', async (t) => {
  const { srv, state } = await startAuthServer(t,
    (principal, req) => principal === 'alice' && req.caller === 'app-a' &&
      req.serviceKey === SERVICE_KEY);
  const c = newClient(srv, {
    authToken: 'token-a',
    caller: 'app-a',
    serviceKey: 'spoofed/other.Service:9.9.9',
  });
  try {
    const resp = await callEcho(c, 'hi');
    assert.strictEqual(resp.message, 'hi');
    assert.strictEqual(state.calls, 1);
    assert.ok(srv.isAuthenticationEnabled());

    c.setMetadata({ authToken: 'token-a' });
    assert.deepStrictEqual(c.getMetadata(), { authToken: 'token-a' });
  } finally {
    c.close();
  }
});

// 流式入口同样在进入 handler 前认证，失败回 STREAM_RST 且不推送数据。
test('node auth rejects stream open before handler', async (t) => {
  const { srv } = await startAuthServer(t);
  let handlerRan = false;
  srv.registerStream(SERVICE_KEY, 'stream', async (pt, pb, sender) => {
    handlerRan = true;
    sender.close();
  });
  const c = newClient(srv);
  try {
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'stream', [], () => EchoResp.create());
    await assert.rejects(bs.recv(), (e) => {
      assert.match(e.message, /UNAUTHORIZED/);
      return true;
    });
    assert.strictEqual(handlerRan, false);
  } finally {
    c.close();
  }
});
