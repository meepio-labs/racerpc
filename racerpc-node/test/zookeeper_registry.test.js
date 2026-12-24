'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');

const racerpc = require('../index.js');
const { InstanceInfo, RegisterOptions } = require('../registry/registry.js');
const {
  ZooKeeperRegistry, basePath, servicePath, nodePrefix, instancePayload,
  decodeInstance, parseServers,
} = require('../registry/zookeeper.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const ENCODED_KEY = 'ZGVmYXVsdC9kZW1vLkVjaG9TZXJ2aWNlOjEuMC4w';
const ZK_ADDR = process.env.RACERPC_ZK_ADDR || '';

function noNodeError() {
  const error = new Error('NODE_NOT_FOUND');
  error.getCode = () => -101;
  return error;
}

class FakeClient extends EventEmitter {
  constructor(settings, shared) {
    super();
    this.options = settings.options;
    this.connectionString = settings.connectionString;
    this.shared = shared;
    this.paths = new Set(['/racerpc']);
    this.nodes = new Map();
    this.childWatchers = new Map();
    this.removed = [];
    this.closed = false;
    this.failChildren = null;
    this.state = { getName: () => 'DISCONNECTED' };
  }

  connect() {
    queueMicrotask(() => {
      if (this.closed) return;
      this.state = { getName: () => 'SYNC_CONNECTED' };
      this.emit('connected');
    });
  }

  close() {
    this.closed = true;
    this.state = { getName: () => 'CLOSED' };
  }

  getState() {
    return this.state;
  }

  disconnect() {
    this.state = { getName: () => 'DISCONNECTED' };
  }

  expire() {
    this.disconnect();
    this.emit('expired');
  }

  mkdirp(path, callback) {
    this.paths.add(path);
    callback(null, path);
  }

  create(path, data, mode, callback) {
    const created = path + String(this.shared.sequence++).padStart(10, '0');
    this.nodes.set(created, { data: Buffer.from(data || []), mode });
    callback(null, created);
  }

  remove(path, callback) {
    this.removed.push(path);
    this.nodes.delete(path);
    callback(null);
  }

  getChildren(path, watcher, callback) {
    if (typeof watcher === 'function' && callback === undefined) {
      callback = watcher;
      watcher = undefined;
    }
    if (this.failChildren) {
      callback(this.failChildren);
      return;
    }
    if (!this.paths.has(path)) {
      callback(noNodeError());
      return;
    }
    if (watcher) this.childWatchers.set(path, watcher);
    const prefix = path + '/';
    const children = [];
    for (const node of this.nodes.keys()) {
      if (!node.startsWith(prefix)) continue;
      const name = node.slice(prefix.length);
      if (name.includes('/')) continue;
      children.push(name);
    }
    callback(null, children);
  }

  getData(path, callback) {
    const node = this.nodes.get(path);
    if (!node) {
      callback(noNodeError());
      return;
    }
    callback(null, node.data);
  }

  addInstance(path, instance) {
    this.nodes.set(path, {
      data: Buffer.from(JSON.stringify(instancePayload(instance))),
      mode: 3,
    });
  }

  fireChildrenChanged(path) {
    const watcher = this.childWatchers.get(path);
    this.childWatchers.delete(path);
    if (watcher) watcher({ type: 'NODE_CHILDREN_CHANGED' });
  }
}

function fakeSdk() {
  const shared = { sequence: 0 };
  const clients = [];
  const sdk = {
    CreateMode: { EPHEMERAL_SEQUENTIAL: 3 },
    createClient(connectionString, options) {
      const client = new FakeClient({ connectionString, options }, shared);
      clients.push(client);
      return client;
    },
  };
  return { sdk, clients };
}

function newInstance(overrides) {
  return new InstanceInfo(Object.assign({
    serviceKey: SERVICE_KEY,
    host: '10.0.0.8',
    port: 20880,
    weight: 1,
    transportType: 'native',
    metadata: { sdk: 'node' },
  }, overrides || {}));
}

function childrenOf(client, path) {
  const prefix = path + '/';
  return [...client.nodes.keys()].filter((node) => node.startsWith(prefix));
}

async function sleep(millis) {
  await new Promise((resolve) => setTimeout(resolve, millis));
}

async function waitFor(predicate, timeoutMs) {
  const deadline = Date.now() + (timeoutMs || 1000);
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await sleep(5);
  }
  throw new Error('condition not met in time');
}

test('zookeeper registry is exported from the public entry', () => {
  assert.strictEqual(typeof racerpc.ZooKeeperRegistry, 'function');
  assert.strictEqual(racerpc.ZooKeeperRegistry, ZooKeeperRegistry);
});

test('zookeeper base path follows namespace and extra.basePath', () => {
  assert.strictEqual(basePath({}), '/racerpc');
  assert.strictEqual(basePath({ namespace: 'gray' }), '/racerpc/gray');
  assert.strictEqual(basePath({ namespace: '/a/b/' }), '/racerpc/a-b');
  assert.strictEqual(basePath({ namespace: 'gray', extra: { basePath: '/custom/' } }), '/custom');
});

test('zookeeper service path is base64url without padding', () => {
  assert.strictEqual(servicePath('/racerpc', SERVICE_KEY), '/racerpc/' + ENCODED_KEY);
  assert.ok(!servicePath('/racerpc', SERVICE_KEY).includes('='));
});

test('zookeeper node prefix keeps host and port readable', () => {
  assert.strictEqual(nodePrefix(newInstance()), '10.0.0.8_20880');
  assert.strictEqual(nodePrefix(newInstance({ host: 'demo-test.local' })), 'demo-test.local_20880');
  assert.strictEqual(nodePrefix(newInstance({ host: '::1' })), '__1_20880');
});

test('zookeeper servers are split from the connect string', () => {
  assert.deepStrictEqual(parseServers('a:2181, b:2181 ,'), ['a:2181', 'b:2181']);
});

test('zookeeper node payload matches Java, Go and Python fields', () => {
  assert.deepStrictEqual(instancePayload(newInstance({ weight: 2 })), {
    host: '10.0.0.8',
    port: 20880,
    weight: 2,
    transportType: 'native',
    metadata: { sdk: 'node' },
  });
});

test('zookeeper node decode reads valid data and skips malformed data', () => {
  const decoded = decodeInstance(SERVICE_KEY,
    Buffer.from(JSON.stringify(instancePayload(newInstance({ weight: 2.5 })))));
  assert.strictEqual(decoded.serviceKey, SERVICE_KEY);
  assert.strictEqual(decoded.address(), '10.0.0.8:20880');
  assert.strictEqual(decoded.weight, 2.5);
  assert.strictEqual(decoded.transportType, 'native');
  assert.deepStrictEqual(decoded.metadata, { sdk: 'node' });
  assert.strictEqual(decodeInstance(SERVICE_KEY, Buffer.alloc(0)), null);
  assert.strictEqual(decodeInstance(SERVICE_KEY, Buffer.from('{')), null);
  assert.strictEqual(decodeInstance(SERVICE_KEY, Buffer.from('[]')), null);
  assert.strictEqual(decodeInstance(SERVICE_KEY, Buffer.from('{"host":"","port":1}')), null);
  assert.strictEqual(decodeInstance(SERVICE_KEY, Buffer.from('{"host":"h","port":0}')), null);
});

test('zookeeper node payload falls back to weight 1', () => {
  assert.strictEqual(instancePayload(newInstance({ weight: 0 })).weight, 1);
  const decoded = decodeInstance(SERVICE_KEY, Buffer.from('{"host":"h","port":1,"weight":"bad"}'));
  assert.strictEqual(decoded.weight, 1);
});

test('zookeeper registry validates address, sdk and timeout options', () => {
  assert.throws(() => new ZooKeeperRegistry({ sdk: {} }), /zookeeper address is required/);
  assert.throws(() => new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk: {} }),
    /npm install node-zookeeper-client/);
  const { sdk } = fakeSdk();
  assert.throws(() => new ZooKeeperRegistry({
    address: '127.0.0.1:2181', sdk, extra: { sessionTimeoutMs: 'abc' },
  }), /invalid sessionTimeoutMs/);
  assert.throws(() => new ZooKeeperRegistry({
    address: '127.0.0.1:2181', sdk, extra: { connectionTimeoutMs: '0' },
  }), /invalid connectionTimeoutMs/);
  assert.throws(() => new ZooKeeperRegistry({
    address: '127.0.0.1:2181', sdk, sessionTimeoutMs: 1.5,
  }), /invalid sessionTimeoutMs/);
});

test('zookeeper register creates one ephemeral sequential node per instance', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({
    address: '127.0.0.1:2181', sdk, extra: { basePath: '/racerpc-it' },
  });
  await registry.ready();
  const instance = newInstance();
  await registry.register(instance);

  const client = clients[0];
  const path = registry.servicePath(SERVICE_KEY);
  let nodes = childrenOf(client, path);
  assert.strictEqual(nodes.length, 1);
  assert.match(nodes[0], /_20880-\d{10}$/);
  assert.strictEqual(client.nodes.get(nodes[0]).mode, 3);
  assert.deepStrictEqual(JSON.parse(client.nodes.get(nodes[0]).data.toString()), instancePayload(instance));

  const first = nodes[0];
  await registry.register(newInstance({ weight: 3 }), new RegisterOptions());
  nodes = childrenOf(client, path);
  assert.strictEqual(nodes.length, 1);
  assert.notStrictEqual(nodes[0], first);
  assert.deepStrictEqual(client.removed, [first]);
  assert.strictEqual(JSON.parse(client.nodes.get(nodes[0]).data.toString()).weight, 3);
  await registry.close();
});

test('zookeeper unregister removes the tracked ephemeral node', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const instance = newInstance();
  await registry.register(instance);

  const client = clients[0];
  const path = registry.servicePath(SERVICE_KEY);
  const [node] = childrenOf(client, path);
  await registry.unregister(instance);
  assert.deepStrictEqual(client.removed, [node]);
  assert.strictEqual(childrenOf(client, path).length, 0);
  await registry.close();
});

test('zookeeper unregister scans nodes when no local tracking exists', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const client = clients[0];
  const path = registry.servicePath(SERVICE_KEY);
  client.paths.add(path);
  client.addInstance(path + '/10.0.0.8_20880-0000000001', newInstance());
  client.addInstance(path + '/10.0.0.9_20880-0000000002', newInstance({ host: '10.0.0.9' }));

  await registry.unregister(newInstance());
  assert.deepStrictEqual(client.removed, [path + '/10.0.0.8_20880-0000000001']);
  await registry.close();
});

test('zookeeper list returns sorted deduped instances', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const client = clients[0];
  const path = registry.servicePath(SERVICE_KEY);
  client.paths.add(path);
  client.addInstance(path + '/b', newInstance({ host: '10.0.0.9' }));
  client.addInstance(path + '/a', newInstance());
  client.addInstance(path + '/a2', newInstance());
  client.nodes.set(path + '/bad', { data: Buffer.from('{'), mode: 0 });

  const instances = await registry.list(SERVICE_KEY);
  assert.deepStrictEqual(instances.map((item) => item.address()),
    ['10.0.0.8:20880', '10.0.0.9:20880']);
  assert.deepStrictEqual(await registry.list('missing/key'), []);
  await registry.close();
});

test('zookeeper list falls back to the last successful snapshot', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const client = clients[0];
  const path = registry.servicePath(SERVICE_KEY);
  client.paths.add(path);
  client.addInstance(path + '/a', newInstance());
  assert.strictEqual((await registry.list(SERVICE_KEY)).length, 1);

  client.failChildren = new Error('zookeeper read failed');
  assert.deepStrictEqual((await registry.list(SERVICE_KEY)).map((item) => item.address()),
    ['10.0.0.8:20880']);
  client.failChildren = null;
  client.disconnect();
  assert.deepStrictEqual((await registry.list(SERVICE_KEY)).map((item) => item.address()),
    ['10.0.0.8:20880']);
  await registry.close();
});

test('zookeeper subscribe pushes the first empty snapshot and later changes', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const client = clients[0];
  const frames = [];
  await registry.subscribe(SERVICE_KEY, null, (key, instances) => {
    frames.push(instances.map((instance) => instance.address()));
  });
  assert.deepStrictEqual(frames, [[]]);
  const path = registry.servicePath(SERVICE_KEY);
  assert.strictEqual(typeof client.childWatchers.get(path), 'function');

  client.addInstance(path + '/10.0.0.8_20880-0000000001', newInstance());
  client.fireChildrenChanged(path);
  await waitFor(() => frames.length === 2);
  assert.deepStrictEqual(frames[1], ['10.0.0.8:20880']);

  await waitFor(() => client.childWatchers.has(path));
  client.fireChildrenChanged(path);
  await sleep(30);
  assert.strictEqual(frames.length, 2);
  await registry.close();
});

test('zookeeper subscription isolates listener failures', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const client = clients[0];
  const path = registry.servicePath(SERVICE_KEY);
  await registry.subscribe(SERVICE_KEY, null, () => {
    throw new Error('listener boom');
  });
  client.addInstance(path + '/10.0.0.8_20880-0000000001', newInstance());
  client.fireChildrenChanged(path);
  await waitFor(async () => (await registry.list(SERVICE_KEY)).length === 1);
  assert.strictEqual((await registry.list(SERVICE_KEY)).length, 1);
  await registry.close();
});

test('zookeeper multicast shares one watch and unsubscribes listeners independently', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const client = clients[0];
  const path = registry.servicePath(SERVICE_KEY);

  const first = [];
  const second = [];
  const firstListener = (key, instances) =>
    first.push(instances.map((instance) => instance.address()));
  const secondListener = (key, instances) =>
    second.push(instances.map((instance) => instance.address()));

  await registry.subscribe(SERVICE_KEY, null, firstListener);
  assert.deepStrictEqual(first, [[]]);
  await registry.subscribe(SERVICE_KEY, null, secondListener);
  assert.deepStrictEqual(second, [[]],
    'late listener should receive the current snapshot immediately');
  assert.strictEqual(client.childWatchers.size, 1, 'listeners must share one watch');

  client.addInstance(path + '/10.0.0.8_20880-0000000001', newInstance());
  client.fireChildrenChanged(path);
  await waitFor(() => first.length === 2 && second.length === 2);
  assert.deepStrictEqual(first[1], ['10.0.0.8:20880']);
  assert.deepStrictEqual(second[1], ['10.0.0.8:20880']);

  assert.strictEqual(registry.unsubscribeListener(SERVICE_KEY, firstListener), true);
  assert.strictEqual(registry._subscriptions.has(SERVICE_KEY), true);
  assert.strictEqual(registry.unsubscribeListener(SERVICE_KEY, () => {}), false);
  assert.strictEqual(registry._subscriptions.has(SERVICE_KEY), true);

  client.addInstance(path + '/10.0.0.9_20880-0000000002', newInstance({
    host: '10.0.0.9',
  }));
  await waitFor(() => client.childWatchers.has(path));
  client.fireChildrenChanged(path);
  await waitFor(() => second.length === 3);
  assert.strictEqual(first.length, 2, 'removed listener must stop receiving updates');
  assert.deepStrictEqual(second[2], ['10.0.0.8:20880', '10.0.0.9:20880']);

  assert.strictEqual(registry.unsubscribeListener(SERVICE_KEY, secondListener), true);
  assert.strictEqual(registry._subscriptions.has(SERVICE_KEY), false);
  await registry.close();
});

test('zookeeper session expiry rebuilds the client and re-registers instances', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({
    address: '127.0.0.1:2181', sdk, reconnectDelayMs: 5,
  });
  await registry.ready();
  const instance = newInstance();
  await registry.register(instance);
  const frames = [];
  await registry.subscribe(SERVICE_KEY, null, (key, instances) => {
    frames.push(instances.length);
  });
  assert.deepStrictEqual(frames, [1]);

  const path = registry.servicePath(SERVICE_KEY);
  const first = clients[0];
  const oldNodes = childrenOf(first, path);
  first.expire();
  // 重连定时器必须持有事件循环，否则 Node 20 下 await ready() 会因循环耗尽而挂起。
  assert.strictEqual(registry._reconnectTimer.hasRef(), true);
  await registry.ready();

  assert.strictEqual(clients.length, 2);
  const second = clients[1];
  const newNodes = childrenOf(second, path);
  assert.strictEqual(newNodes.length, 1);
  assert.notStrictEqual(newNodes[0], oldNodes[0]);
  assert.strictEqual(typeof second.childWatchers.get(path), 'function');
  assert.deepStrictEqual(frames, [1]);
  await registry.close();
});

test('zookeeper close stops subscriptions and tolerates repeated calls', async () => {
  const { sdk, clients } = fakeSdk();
  const registry = new ZooKeeperRegistry({ address: '127.0.0.1:2181', sdk });
  await registry.ready();
  const frames = [];
  await registry.subscribe(SERVICE_KEY, null, () => frames.push(1));
  await registry.close();
  await registry.close();
  assert.strictEqual(clients[0].closed, true);
  await assert.rejects(() => registry.list(SERVICE_KEY), /zookeeper registry closed/);
  await assert.rejects(() => registry.register(newInstance()), /zookeeper registry closed/);
  assert.deepStrictEqual(frames, [1]);
});

test('zookeeper integration: register, discover, subscribe and unregister', {
  skip: ZK_ADDR ? false : 'RACERPC_ZK_ADDR not set',
}, async () => {
  const base = '/racerpc-it-' + Date.now().toString(36) + '-' +
    Math.random().toString(36).slice(2, 8);
  const registry = new ZooKeeperRegistry({
    address: ZK_ADDR,
    extra: { basePath: base, sessionTimeoutMs: '10000', connectionTimeoutMs: '10000' },
  });
  const sdk = require('node-zookeeper-client');
  const raw = sdk.createClient(ZK_ADDR, { sessionTimeout: 10000 });
  const instance = newInstance({ host: '127.0.0.1', port: 20880 });
  const path = servicePath(base, SERVICE_KEY);
  try {
    await registry.ready();
    const frames = [];
    await registry.subscribe(SERVICE_KEY, null, (key, instances) => {
      frames.push(instances.map((item) => item.address()));
    });
    assert.deepStrictEqual(frames, [[]]);

    await registry.register(instance);
    await waitFor(() => frames.length > 1 && frames[frames.length - 1].length === 1, 5000);
    assert.deepStrictEqual(frames[frames.length - 1], ['127.0.0.1:20880']);

    await registry.register(instance);
    await sleep(200);
    assert.strictEqual((await registry.list(SERVICE_KEY)).length, 1);

    // 其他 SDK 按同一路径布局写入的节点，Node 侧可以直接发现。
    await new Promise((resolve, reject) => {
      raw.once('connected', resolve);
      raw.once('authenticationFailed', () => reject(new Error('zookeeper auth failed')));
      raw.connect();
    });
    await new Promise((resolve, reject) => {
      raw.mkdirp(path, (error) => (error ? reject(error) : resolve()));
    });
    await new Promise((resolve, reject) => {
      raw.create(path + '/10.1.1.1_9000-', Buffer.from(JSON.stringify({
        host: '10.1.1.1',
        port: 9000,
        weight: 2,
        transportType: 'native',
        metadata: { sdk: 'java' },
      })), sdk.CreateMode.EPHEMERAL_SEQUENTIAL,
      (error) => (error ? reject(error) : resolve()));
    });
    await waitFor(async () => (await registry.list(SERVICE_KEY)).length === 2, 5000);
    const discovered = await registry.list(SERVICE_KEY);
    assert.deepStrictEqual(discovered.map((item) => item.address()),
      ['10.1.1.1:9000', '127.0.0.1:20880']);
    const foreign = discovered.find((item) => item.address() === '10.1.1.1:9000');
    assert.strictEqual(foreign.weight, 2);
    assert.strictEqual(foreign.metadata.sdk, 'java');

    await registry.unregister(instance);
    await waitFor(async () => (await registry.list(SERVICE_KEY)).length === 1, 5000);
  } finally {
    await registry.close();
    await new Promise((resolve) => {
      raw.removeRecursive(base, () => resolve());
    });
    try {
      raw.close();
    } catch (_) {
      // 会话已关闭时忽略。
    }
  }
});
