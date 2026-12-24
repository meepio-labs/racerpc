'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { ClusterClient } = require('../cluster/cluster.js');
const { StaticRegistry, InstanceInfo } = require('../registry/registry.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

async function startServer(tag) {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes) => {
    const req = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: req.message, from: tag });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  return srv;
}

function startCluster(servers, options) {
  const registry = new StaticRegistry();
  const cluster = new ClusterClient(registry, Object.assign({ loadBalance: 'roundrobin' }, options));
  cluster.subscribe(SERVICE_KEY);
  for (const srv of servers) {
    const addr = srv.actualAddr();
    registry.register(new InstanceInfo({
      serviceKey: SERVICE_KEY, host: addr.host, port: addr.port,
    }));
  }
  return { registry, cluster };
}

test('cluster round robin reaches both instances', async () => {
  const s1 = await startServer('s1');
  const s2 = await startServer('s2');
  const { registry, cluster } = startCluster([s1, s2], {});
  try {
    const seen = new Set();
    for (let i = 0; i < 4; i++) {
      const resp = await cluster.call(SERVICE_KEY, 'echo',
        [EchoReq.create({ message: 'hi' })], EchoResp);
      seen.add(resp.from);
    }
    assert.deepStrictEqual([...seen].sort(), ['s1', 's2']);
  } finally {
    cluster.close();
    registry.close();
    s1.stop();
    s2.stop();
  }
});

test('cluster fails over idempotent network errors', async () => {
  const s1 = await startServer('s1');
  const s2 = await startServer('s2');
  const { registry, cluster } = startCluster([s1, s2], { retries: 2, idempotent: true });
  try {
    s1.stop();
    s1.disconnectAll();
    const resp = await cluster.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'retry' })], EchoResp);
    assert.strictEqual(resp.from, 's2');
  } finally {
    cluster.close();
    registry.close();
    s1.stop();
    s2.stop();
  }
});

test('cluster does not retry a non-idempotent call', async () => {
  const s1 = await startServer('s1');
  const s2 = await startServer('s2');
  const { registry, cluster } = startCluster([s1, s2], { retries: 2, idempotent: true });
  try {
    s1.stop();
    s1.disconnectAll();
    await assert.rejects(cluster.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message: 'once' })], EchoResp, { idempotent: false }));
  } finally {
    cluster.close();
    registry.close();
    s1.stop();
    s2.stop();
  }
});

test('static registry notifies on register and unregister', () => {
  const registry = new StaticRegistry();
  const snapshots = [];
  registry.subscribe(SERVICE_KEY, null, (svc, instances) => snapshots.push(instances.length));
  const instance = new InstanceInfo({ serviceKey: SERVICE_KEY, host: '127.0.0.1', port: 1234 });
  registry.register(instance);
  registry.unregister(instance);
  assert.deepStrictEqual(snapshots, [1, 0]);
});

// 关闭必须退订，并在之后忽略注册中心推送，否则会重新建连并泄漏连接。
test('cluster close unsubscribes and ignores late registry updates', () => {
  const registry = new StaticRegistry();
  const cluster = new ClusterClient(registry, {});
  cluster.subscribe(SERVICE_KEY);
  assert.strictEqual(registry._groups.has(SERVICE_KEY), true);
  cluster.close();
  assert.strictEqual(registry._groups.has(SERVICE_KEY), false);
  registry.register(new InstanceInfo({
    serviceKey: SERVICE_KEY, host: '127.0.0.1', port: 1,
  }));
  assert.strictEqual(cluster._pools.size, 0);
  assert.strictEqual(cluster._subscriptions.length, 0);
  assert.throws(() => cluster.subscribe(SERVICE_KEY), /cluster client closed/);
});

test('cluster close keeps sibling subscriptions on the same service key', () => {
  const registry = new StaticRegistry();
  const first = new ClusterClient(registry, {});
  const second = new ClusterClient(registry, {});
  first.subscribe(SERVICE_KEY);
  second.subscribe(SERVICE_KEY);
  assert.strictEqual(registry._groups.get(SERVICE_KEY).size, 2);

  first.close();
  assert.strictEqual(registry._groups.get(SERVICE_KEY).size, 1);

  registry.register(new InstanceInfo({
    serviceKey: SERVICE_KEY, host: '127.0.0.1', port: 18888,
  }));
  assert.strictEqual((second._pools.get(SERVICE_KEY) || []).length, 1);
  second.close();
  assert.strictEqual(registry._groups.has(SERVICE_KEY), false);
  registry.close();
});

test('cluster subscribe is idempotent for one service key', () => {
  const registry = new StaticRegistry();
  const cluster = new ClusterClient(registry, {});
  cluster.subscribe(SERVICE_KEY);
  cluster.subscribe(SERVICE_KEY);
  assert.strictEqual(registry._groups.get(SERVICE_KEY).size, 1);
  cluster.close();
  assert.strictEqual(registry._groups.has(SERVICE_KEY), false);
  registry.close();
});

test('cluster close is idempotent and rejects later calls', async () => {
  const registry = new StaticRegistry();
  const cluster = new ClusterClient(registry, {});
  cluster.subscribe(SERVICE_KEY);
  cluster.close();
  cluster.close();
  await assert.rejects(
    cluster.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp),
    /cluster client closed/);
});
