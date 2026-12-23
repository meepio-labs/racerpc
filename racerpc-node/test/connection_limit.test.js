'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function waitForClose(sock) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('connection stayed open')), 2000);
    sock.once('close', () => { clearTimeout(timer); resolve(); });
  });
}

async function waitForNoAdmitted(srv) {
  const deadline = Date.now() + 2000;
  while (srv._admitted.size > 0) {
    if (Date.now() > deadline) {
      throw new Error('connection slot was not released');
    }
    await new Promise((r) => setTimeout(r, 10));
  }
}

test('node rejects connections over limit', async () => {
  const srv = new Server();
  srv.setMaxConnections(1);
  srv.register(SERVICE_KEY, 'echo', async (pt, pb) => {
    const req = EchoReq.decode(pb[0]);
    return EchoResp.create({ message: req.message, from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  try {
    const first = new Client([addr.host, addr.port]);
    const r1 = await first.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'first' })], EchoResp);
    assert.strictEqual(r1.message, 'first');

    const extra = net.connect({ host: addr.host, port: addr.port });
    extra.on('error', () => {});
    await waitForClose(extra);

    const r2 = await first.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'alive' })], EchoResp);
    assert.strictEqual(r2.message, 'alive');
    first.close();
    await waitForNoAdmitted(srv);

    const second = new Client([addr.host, addr.port]);
    const r3 = await second.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'second' })], EchoResp);
    assert.strictEqual(r3.message, 'second');
    second.close();
  } finally {
    srv.stop();
  }
});
