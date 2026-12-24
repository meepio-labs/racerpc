'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');
const { StaticRegistry, InstanceInfo } = require('../registry/registry.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

test('provider publishes actual address and unregisters on shutdown', async () => {
  const registry = new StaticRegistry();
  const server = new Server();
  server.publish(registry, new InstanceInfo({ serviceKey: SERVICE_KEY }));
  await server.start({ host: '127.0.0.1', port: 0 });

  const registered = registry.list(SERVICE_KEY);
  assert.strictEqual(registered.length, 1);
  assert.strictEqual(registered[0].host, '127.0.0.1');
  assert.strictEqual(registered[0].port, server.actualAddr().port);
  assert.strictEqual(registered[0].transportType, 'native');

  assert.strictEqual(await server.shutdown(2000), true);
  assert.deepStrictEqual(registry.list(SERVICE_KEY), []);
  registry.close();
});

test('registration failure closes the listener and rejects start', async () => {
  const registry = new StaticRegistry();
  registry.register = async () => { throw new Error('registry down'); };
  const server = new Server();
  server.publish(registry, new InstanceInfo({ serviceKey: SERVICE_KEY }));

  await assert.rejects(server.start({ host: '127.0.0.1', port: 0 }), /registry down/);
  const address = server.actualAddr();
  await assert.rejects(connect(address), /ECONNREFUSED/);
  registry.close();
});

test('shutdown unregisters before waiting for inflight requests', async () => {
  const registry = new StaticRegistry();
  let unregistered;
  const unregisteredPromise = new Promise((resolve) => { unregistered = resolve; });
  const originalUnregister = registry.unregister.bind(registry);
  let unregisterSnapshot = null;
  let server;
  registry.unregister = async (instance) => {
    unregisterSnapshot = {
      listening: !!server._ln && server._ln.listening,
      inflight: server.inflight(),
    };
    await originalUnregister(instance);
    unregistered();
  };

  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let handlerStarted;
  const handlerStartedPromise = new Promise((resolve) => { handlerStarted = resolve; });
  server = new Server();
  server.publish(registry, new InstanceInfo({ serviceKey: SERVICE_KEY }));
  server.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes) => {
    handlerStarted();
    await gate;
    const request = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: request.message, from: 'node' });
  });
  await server.start({ host: '127.0.0.1', port: 0 });

  const client = new Client([server.actualAddr().host, server.actualAddr().port]);
  const call = client.call(SERVICE_KEY, 'echo',
    [EchoReq.create({ message: 'inflight' })], EchoResp);
  await handlerStartedPromise;

  const shutdown = server.shutdown(3000);
  await unregisteredPromise;
  assert.deepStrictEqual(unregisterSnapshot, { listening: true, inflight: 1 });
  assert.strictEqual(server.inflight(), 1);

  release();
  assert.strictEqual(await shutdown, true);
  assert.strictEqual((await call).message, 'inflight');
  client.close();
  registry.close();
});

test('wildcard listen address is not published', async () => {
  const registry = new StaticRegistry();
  const server = new Server();
  server.publish(registry, new InstanceInfo({ serviceKey: SERVICE_KEY }));
  await server.start({ host: '0.0.0.0', port: 0 });
  try {
    const instance = registry.list(SERVICE_KEY)[0];
    assert.ok(instance.host);
    assert.ok(!['0.0.0.0', '::', '[::]'].includes(instance.host));
  } finally {
    await server.shutdown(2000);
    registry.close();
  }
});

function connect(address) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection(address.port, address.host, () => {
      socket.destroy();
      resolve();
    });
    socket.once('error', reject);
  });
}
