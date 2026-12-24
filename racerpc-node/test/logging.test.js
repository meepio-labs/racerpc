'use strict';

// 结构化日志测试：注入 logger 与生产默认 logger。

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');
const { createLogger, defaultLogger } = require('../logging/logging.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function captureLogger() {
  const records = [];
  const fn = (level, msg, fields) => {
    records.push({ level, msg, fields: Object.assign({}, fields) });
  };
  fn.records = records;
  fn.find = (sub) => records.filter((r) => r.msg.indexOf(sub) !== -1);
  return fn;
}

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

test('server listening log', async () => {
  const log = captureLogger();
  const srv = new Server();
  srv.setLogger(log);
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const hits = log.find('listening');
    assert.ok(hits.length >= 1, 'no listening log: ' + JSON.stringify(log.records));
    assert.strictEqual(hits[0].level, 'info');
    assert.ok(hits[0].fields.addr, 'listening missing addr');
  } finally {
    await srv.stop();
  }
});

test('server reject draining log', async () => {
  const log = captureLogger();
  const srv = new Server();
  srv.setLogger(log);
  srv.setMaxInflight(16);
  // gated handler 占住 inflight，让 shutdown 进入等待窗口
  let release;
  const gate = new Promise((res) => { release = res; });
  srv.register(SERVICE_KEY, 'echo', async () => {
    await gate;
    return EchoResp.create({ message: 'ok' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    // 发一个请求占住 inflight（handler 卡在 gate）
    const bg = c.call(SERVICE_KEY, 'echo', [EchoReq.create()], EchoResp).catch(() => {});
    await sleep(100);
    // 触发 shutdown：draining=true，inflight>0 进入等待窗口
    srv.shutdown(3000).catch(() => {});
    await sleep(50);
    // 此时 draining=true 且 listener 还没关（inflight>0），发第二个请求应被拒
    try { await c.call(SERVICE_KEY, 'echo', [EchoReq.create()], EchoResp); } catch (_) {}
    release();
    await bg;
    const deadline = Date.now() + 1000;
    while (Date.now() < deadline && log.find('reject: draining').length === 0) {
      await sleep(20);
    }
    const hits = log.find('reject: draining');
    assert.ok(hits.length >= 1, 'no reject:draining log: ' + JSON.stringify(log.records));
    assert.strictEqual(hits[0].level, 'warn');
  } finally {
    c.close();
    await srv.shutdown(500);
  }
});

test('server reject inflight full log', async () => {
  const log = captureLogger();
  const srv = new Server();
  srv.setLogger(log);
  srv.setMaxInflight(1);
  let release;
  const gate = new Promise((res) => { release = res; });
  srv.register(SERVICE_KEY, 'echo', async () => {
    await gate;
    return EchoResp.create({ message: 'ok' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    const calls = [];
    for (let i = 0; i < 3; i++) {
      calls.push(c.call(SERVICE_KEY, 'echo', [EchoReq.create()], EchoResp).catch(() => {}));
    }
    await sleep(200);
    release();
    await Promise.all(calls);
    const deadline = Date.now() + 1000;
    while (Date.now() < deadline && log.find('inflight full').length === 0) {
      await sleep(20);
    }
    const hits = log.find('inflight full');
    assert.ok(hits.length >= 1, 'no inflight full log: ' + JSON.stringify(log.records));
    assert.strictEqual(hits[0].level, 'warn');
    assert.ok('inflight' in hits[0].fields, 'inflight full missing inflight field');
  } finally {
    c.close();
    await srv.stop();
  }
});

test('server handler panic log', async () => {
  const log = captureLogger();
  const srv = new Server();
  srv.setLogger(log);
  srv.setMaxInflight(16);
  srv.register(SERVICE_KEY, 'echo', async () => { throw new Error('boom'); });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    try { await c.call(SERVICE_KEY, 'echo', [EchoReq.create()], EchoResp); } catch (_) {}
    const deadline = Date.now() + 1000;
    while (Date.now() < deadline && log.find('handler panic').length === 0) {
      await sleep(20);
    }
    const hits = log.find('handler panic');
    assert.ok(hits.length >= 1, 'no handler panic log: ' + JSON.stringify(log.records));
    assert.strictEqual(hits[0].level, 'warn');
  } finally {
    c.close();
    await srv.stop();
  }
});

test('server shutdown logs', async () => {
  const log = captureLogger();
  const srv = new Server();
  srv.setLogger(log);
  await srv.start({ host: '127.0.0.1', port: 0 });
  await sleep(50);
  await srv.shutdown(2000);
  assert.ok(log.find('draining started').length >= 1,
    'no draining started: ' + JSON.stringify(log.records));
  assert.ok(log.find('shutdown: done').length >= 1,
    'no shutdown:done: ' + JSON.stringify(log.records));
});

test('client dial failed log', async () => {
  const log = captureLogger();
  // 连不存在的端口（异步 error 事件）
  const c = new Client(['127.0.0.1', 1], { logger: log });
  try {
    const deadline = Date.now() + 2000;
    while (Date.now() < deadline && log.find('dial failed').length === 0) {
      await sleep(20);
    }
    const hits = log.find('dial failed');
    assert.ok(hits.length >= 1, 'no dial failed log: ' + JSON.stringify(log.records));
    assert.strictEqual(hits[0].level, 'warn');
  } finally {
    c.close();
  }
});

test('client connected log', async () => {
  const log = captureLogger();
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ message: 'ok' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], { logger: log });
    try {
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline && log.find('connected').length === 0) {
        await sleep(20);
      }
      const hits = log.find('connected');
      assert.ok(hits.length >= 1, 'no connected log: ' + JSON.stringify(log.records));
      assert.strictEqual(hits[0].level, 'info');
    } finally {
      c.close();
    }
  } finally {
    await srv.stop();
  }
});

test('default logger filters info and emits warning records', () => {
  const records = [];
  const log = createLogger({
    level: 'warn',
    stream: { write: (line) => records.push(JSON.parse(line)) },
  });
  log('info', 'rpc connected', { addr: ['127.0.0.1', 18888] });
  log('warn', 'rpc dial failed', { addr: ['127.0.0.1', 1], err: 'refused' });

  assert.strictEqual(records.length, 1, JSON.stringify(records));
  assert.strictEqual(records[0].level, 'warn');
  assert.strictEqual(records[0].msg, 'rpc dial failed');
  assert.strictEqual(records[0].err, 'refused');
  assert.strictEqual(typeof defaultLogger, 'function');
});

test('default logger can be disabled', () => {
  const records = [];
  const log = createLogger({
    level: 'off',
    stream: { write: (line) => records.push(line) },
  });
  log('error', 'hidden');
  assert.deepEqual(records, []);
});
