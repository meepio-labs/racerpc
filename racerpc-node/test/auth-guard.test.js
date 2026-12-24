'use strict';

const { test } = require('node:test');
const assert = require('node:assert');

const { Server } = require('../server/server.js');

// 未配置认证时的启动兜底：requireAuth 打开必须启动失败，默认放行。
test('requireAuth without authenticator fails start', async () => {
  const srv = new Server({ requireAuth: true });
  await assert.rejects(
    () => srv.start({ host: '127.0.0.1', port: 0 }),
    /authentication is required/,
  );
});

test('setRequireAuth enables the guard', async () => {
  const srv = new Server();
  srv.setRequireAuth(true);
  await assert.rejects(
    () => srv.start({ host: '127.0.0.1', port: 0 }),
    /authentication is required/,
  );
});

test('default start without authenticator succeeds', async (t) => {
  const srv = new Server();
  srv.setLogger(() => {});
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => { if (!srv._stopped) srv.stop(); });
  assert.equal(srv.isAuthenticationEnabled(), false);
});

test('requireAuth is satisfied by an authenticator', async (t) => {
  const srv = new Server({ requireAuth: true });
  srv.setAuthenticator(() => 'caller');
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => { if (!srv._stopped) srv.stop(); });
  assert.equal(srv.isAuthenticationEnabled(), true);
});
