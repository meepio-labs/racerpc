'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function tlsConfigs() {
  const base = path.join(__dirname, '..', '..', 'testdata', 'tls');
  return {
    tls: {
      key: fs.readFileSync(path.join(base, 'server.key')),
      cert: fs.readFileSync(path.join(base, 'server.crt')),
      ca: fs.readFileSync(path.join(base, 'ca.crt')),
      requestCert: true,
      rejectUnauthorized: true,
    },
    client: {
      ca: fs.readFileSync(path.join(base, 'ca.crt')),
      cert: fs.readFileSync(path.join(base, 'client.crt')),
      key: fs.readFileSync(path.join(base, 'client.key')),
      servername: 'localhost',
    },
  };
}

async function startServer(serverTls) {
  const srv = new Server({ tls: serverTls });
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes) => {
    const req = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: req.message, from: 'node-tls-server' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  return srv;
}

async function callEcho(client, message) {
  const resp = await client.call(SERVICE_KEY, 'echo',
    [EchoReq.create({ message })], EchoResp);
  assert.strictEqual(resp.message, message);
  assert.strictEqual(resp.from, 'node-tls-server');
  return resp;
}

test('node mutual TLS unary self loop', async () => {
  const tls = tlsConfigs();
  const srv = await startServer(tls.tls);
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], { tls: tls.client });
    try {
      await callEcho(c, 'tls');
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }
});

test('node TLS reconnect reuses TLS options', async () => {
  const tls = tlsConfigs();
  const srv = await startServer(tls.tls);
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], {
      autoReconnect: true,
      reconnectInitialMs: 20,
      reconnectMaxMs: 200,
      tls: tls.client,
    });
    try {
      await callEcho(c, 'before');
      srv.disconnectAll();

      const deadline = Date.now() + 3000;
      let lastErr = null;
      while (Date.now() < deadline) {
        try {
          await callEcho(c, 'after');
          return;
        } catch (e) {
          lastErr = e;
        }
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      assert.fail('TLS reconnect did not recover within 3s, lastErr=' + lastErr);
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }
});
