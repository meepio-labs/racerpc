'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');
const metrics = require('../metrics/metrics.js');

const SERVICE_KEY = 'default/ratelimit.Metrics:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function metricValue(body, service, result) {
  const serviceLabel = `service="${service}"`;
  const resultLabel = `result="${result}"`;
  const line = body.split('\n').find((candidate) =>
    candidate.startsWith('rpc_governance_ratelimit_total{') &&
    candidate.includes(serviceLabel) &&
    candidate.includes(resultLabel));
  return line ? Number(line.split(' ').at(-1)) : 0;
}

test('provider rate limit covers unary and stream with a method-level key', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () =>
    EchoResp.create({ message: 'unary-ok' }));
  srv.registerStream(SERVICE_KEY, 'events', async (paramTypes, paramBytes, sender) => {
    sender.send(EchoResp.create({ message: 'stream-ok' }));
    sender.close();
  });

  const used = new Set();
  const keys = new Map();
  srv.setRateLimiter((key) => {
    keys.set(key, (keys.get(key) || 0) + 1);
    if (used.has(key)) return false;
    used.add(key);
    return true;
  }, (serviceKey, methodName) => serviceKey + '#' + methodName);

  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    try {
      const first = await c.call(SERVICE_KEY, 'echo',
        [EchoReq.create({ message: 'first' })], EchoResp);
      assert.strictEqual(first.message, 'unary-ok');
      await assert.rejects(
        c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'second' })], EchoResp),
        (err) => err.code === 'LIMIT');

      const firstStream = await c.invokeBidiStream(SERVICE_KEY, 'events', [],
        () => EchoResp.create());
      const firstMsg = await firstStream.recv();
      assert.strictEqual(firstMsg.message, 'stream-ok');
      assert.strictEqual(await firstStream.recv(), null);

      const secondStream = await c.invokeBidiStream(SERVICE_KEY, 'events', [],
        () => EchoResp.create());
      await assert.rejects(secondStream.recv(), (err) =>
        String(err.message).includes('LIMIT'));
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }

  for (const method of ['echo', 'events']) {
    assert.strictEqual(keys.get(SERVICE_KEY + '#' + method), 2);
  }
  const body = await metrics.render();
  assert.strictEqual(metricValue(body, SERVICE_KEY, 'allow'), 2);
  assert.strictEqual(metricValue(body, SERVICE_KEY, 'limit'), 2);
});
