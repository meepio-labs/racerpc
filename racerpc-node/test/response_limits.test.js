'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client, RpcError } = require('../client/client.js');
const { MAX_BODY_LENGTH } = require('../frame/frame.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

test('node oversized unary response returns SERIALIZE and keeps connection', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'too_large', async () =>
    EchoResp.create({ message: 'x'.repeat(MAX_BODY_LENGTH + 1) }));
  srv.register(SERVICE_KEY, 'echo', async (pt, pb) => {
    const req = EchoReq.decode(pb[0]);
    return EchoResp.create({ message: req.message, from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    try {
      await assert.rejects(
        c.call(SERVICE_KEY, 'too_large', [EchoReq.create({ message: 'x' })], EchoResp,
          { timeoutMs: 2000 }),
        (e) => e instanceof RpcError && e.code === 'SERIALIZE' &&
          /provider failed to encode response/.test(e.message),
      );
      const resp = await c.call(SERVICE_KEY, 'echo',
        [EchoReq.create({ message: 'after' })], EchoResp, { timeoutMs: 2000 });
      assert.strictEqual(resp.message, 'after');
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }
});
