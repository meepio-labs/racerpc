'use strict';

const { test } = require('node:test');
const assert = require('node:assert');

const { Server } = require('../server/server.js');

// 没 start 之前报 listener-not-bound，探针不会放流量进来。
test('node readiness before start', () => {
  const srv = new Server();
  const snap = srv.readiness();
  assert.strictEqual(snap.ready, false);
  assert.strictEqual(snap.listening, false);
  assert.strictEqual(snap.draining, false);
  assert.strictEqual(snap.reason, 'listener-not-bound');
  assert.strictEqual(srv.isReady(), false);
});

test('node readiness after start', async () => {
  const srv = new Server();
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const snap = srv.readiness();
    assert.strictEqual(snap.ready, true);
    assert.strictEqual(snap.listening, true);
    assert.strictEqual(snap.draining, false);
    assert.strictEqual(snap.reason, 'serving');
    assert.deepStrictEqual(snap.addr, srv.actualAddr());
    assert.strictEqual(srv.isReady(), true);
  } finally {
    await srv.stop();
  }
});

// 摘流瞬间就不再 ready，避免探针把新流量打进正在停机的实例。
test('node readiness while draining', async () => {
  const srv = new Server();
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    srv._draining = true;
    const snap = srv.readiness();
    assert.strictEqual(snap.ready, false);
    assert.strictEqual(snap.listening, true);
    assert.strictEqual(snap.draining, true);
    assert.strictEqual(snap.reason, 'draining');
    assert.strictEqual(srv.isReady(), false);
  } finally {
    await srv.stop();
  }
});

test('node readiness after stop', async () => {
  const srv = new Server();
  await srv.start({ host: '127.0.0.1', port: 0 });
  await srv.stop();
  const snap = srv.readiness();
  assert.strictEqual(snap.ready, false);
  assert.strictEqual(snap.listening, false);
  assert.strictEqual(srv.isReady(), false);
});

