'use strict';

const { test } = require('node:test');
const assert = require('node:assert');

const racerpc = require('../index.js');
const {
  AP, CP, InstanceInfo, RegisterOptions,
} = require('../registry/registry.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

test('nacos registry is exported from the public entry', () => {
  assert.strictEqual(racerpc.NacosRegistry, racerpc.NacosRegistry);
  assert.strictEqual(typeof racerpc.NacosRegistry, 'function');
});

test('nacos register maps instance metadata and CP consistency', async () => {
  const requests = [];
  const registry = new racerpc.NacosRegistry({
    serverAddr: 'nacos.internal:8848',
    namespace: 'gray',
    groupName: 'rpc',
    transport: async (request) => {
      requests.push(request);
      return { statusCode: 200, body: 'ok', headers: {} };
    },
  });
  await registry.register(new InstanceInfo({
    serviceKey: SERVICE_KEY,
    host: '10.0.0.8',
    port: 18888,
    weight: 2.5,
    transportType: 'native',
    metadata: { zone: 'az1' },
  }), new RegisterOptions(CP, false));

  assert.strictEqual(requests.length, 1);
  assert.strictEqual(requests[0].method, 'POST');
  const url = new URL(requests[0].url);
  assert.strictEqual(url.origin, 'http://nacos.internal:8848');
  assert.strictEqual(url.pathname, '/nacos/v1/ns/instance');
  assert.strictEqual(url.searchParams.get('serviceName'), SERVICE_KEY);
  assert.strictEqual(url.searchParams.get('namespaceId'), 'gray');
  assert.strictEqual(url.searchParams.get('groupName'), 'rpc');
  assert.strictEqual(url.searchParams.get('ip'), '10.0.0.8');
  assert.strictEqual(url.searchParams.get('port'), '18888');
  assert.strictEqual(url.searchParams.get('weight'), '2.5');
  assert.strictEqual(url.searchParams.get('ephemeral'), 'false');
  assert.deepStrictEqual(JSON.parse(url.searchParams.get('metadata')), {
    zone: 'az1', transportType: 'native',
  });
  registry.close();
});

test('nacos login token is attached to naming requests', async () => {
  const requests = [];
  const registry = new racerpc.NacosRegistry({
    serverAddr: 'http://nacos.internal:8848',
    username: 'nacos',
    password: 'secret',
    transport: async (request) => {
      requests.push(request);
      if (request.url.includes('/auth/login')) {
        return { statusCode: 200, body: JSON.stringify({ accessToken: 'token-1' }) };
      }
      return { statusCode: 200, body: 'ok' };
    },
  });
  await registry.register(new InstanceInfo({
    serviceKey: SERVICE_KEY, host: '10.0.0.8', port: 18888,
  }));

  assert.strictEqual(requests.length, 2);
  assert.ok(requests[0].url.endsWith('/nacos/v1/auth/login'));
  assert.strictEqual(new URL(requests[1].url).searchParams.get('accessToken'), 'token-1');
  registry.close();
});

test('nacos list converts metadata and falls back to cache', async () => {
  let calls = 0;
  const registry = new racerpc.NacosRegistry({
    serverAddr: 'nacos.internal:8848',
    transport: async () => {
      calls++;
      if (calls > 1) return { statusCode: 503, body: 'unavailable' };
      return {
        statusCode: 200,
        body: JSON.stringify({
          hosts: [{
            ip: '10.0.0.9', port: 18889, weight: 1.5,
            metadata: JSON.stringify({ transportType: 'native', zone: 'az2' }),
          }],
        }),
      };
    },
  });

  const first = await registry.list(SERVICE_KEY);
  assert.strictEqual(first.length, 1);
  assert.strictEqual(first[0].address(), '10.0.0.9:18889');
  assert.strictEqual(first[0].transportType, 'native');
  assert.strictEqual(first[0].metadata.zone, 'az2');

  const cached = await registry.list(SERVICE_KEY);
  assert.strictEqual(cached.length, 1);
  assert.strictEqual(cached[0].address(), '10.0.0.9:18889');
  registry.close();
});

test('nacos subscribe pushes the initial snapshot and stops after unsubscribe', async () => {
  let calls = 0;
  const registry = new racerpc.NacosRegistry({
    serverAddr: 'nacos.internal:8848',
    pollIntervalMs: 10,
    transport: async () => {
      calls++;
      return {
        statusCode: 200,
        body: JSON.stringify({ hosts: [{ ip: '10.0.0.9', port: 18889, metadata: {} }] }),
      };
    },
  });
  const updates = [];
  await registry.subscribe(SERVICE_KEY, null, (serviceKey, instances) => {
    updates.push({ serviceKey, instances });
  });
  assert.strictEqual(updates.length, 1);
  assert.strictEqual(updates[0].serviceKey, SERVICE_KEY);
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.strictEqual(updates.length, 1, 'unchanged snapshots should not be repushed');

  registry.unsubscribe(SERVICE_KEY);
  const callsAtUnsubscribe = calls;
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.strictEqual(calls, callsAtUnsubscribe);
  registry.close();
});

test('nacos multicast shares one poller and unsubscribes listeners independently', async () => {
  let calls = 0;
  let hosts = [{ ip: '10.0.0.9', port: 18889, metadata: {} }];
  const registry = new racerpc.NacosRegistry({
    serverAddr: 'nacos.internal:8848',
    pollIntervalMs: 10,
    transport: async () => {
      calls++;
      return { statusCode: 200, body: JSON.stringify({ hosts }) };
    },
  });

  const first = [];
  const second = [];
  const firstListener = (serviceKey, instances) =>
    first.push(instances.map((instance) => instance.address()));
  const secondListener = (serviceKey, instances) =>
    second.push(instances.map((instance) => instance.address()));

  await registry.subscribe(SERVICE_KEY, null, firstListener);
  assert.deepStrictEqual(first, [['10.0.0.9:18889']]);
  const callsAfterFirst = calls;

  await registry.subscribe(SERVICE_KEY, null, secondListener);
  assert.deepStrictEqual(second, [['10.0.0.9:18889']],
    'late listener should receive the latest snapshot immediately');
  assert.strictEqual(calls, callsAfterFirst, 'joining listener must reuse the existing poller');
  assert.strictEqual(registry._subscriptions.size, 1);
  assert.strictEqual(registry._subscriptions.get(SERVICE_KEY).group.size, 2);

  hosts = [
    { ip: '10.0.0.9', port: 18889, metadata: {} },
    { ip: '10.0.0.10', port: 18889, metadata: {} },
  ];
  await waitFor(() => first.length === 2 && second.length === 2);
  assert.deepStrictEqual(first[1], ['10.0.0.9:18889', '10.0.0.10:18889']);
  assert.deepStrictEqual(second[1], ['10.0.0.9:18889', '10.0.0.10:18889']);

  assert.strictEqual(registry.unsubscribeListener(SERVICE_KEY, firstListener), true);
  assert.strictEqual(registry._subscriptions.has(SERVICE_KEY), true);
  hosts = [{ ip: '10.0.0.11', port: 18889, metadata: {} }];
  await waitFor(() => second.length === 3);
  assert.strictEqual(first.length, 2, 'removed listener must stop receiving updates');
  assert.deepStrictEqual(second[2], ['10.0.0.11:18889']);

  assert.strictEqual(registry.unsubscribeListener(SERVICE_KEY, secondListener), true);
  assert.strictEqual(registry._subscriptions.has(SERVICE_KEY), false);
  const callsAtStop = calls;
  await sleep(40);
  assert.strictEqual(calls, callsAtStop, 'last listener removal must stop the poller');
  registry.close();
});

test('nacos unregister preserves the registered ephemeral flag and group alias', async () => {
  const requests = [];
  const registry = new racerpc.NacosRegistry({
    serverAddr: 'nacos.internal:8848',
    group: 'racerpc-it',
    cluster: 'gray',
    transport: async (request) => {
      requests.push(request);
      return { statusCode: 200, body: 'ok', headers: {} };
    },
  });
  const instance = new InstanceInfo({
    serviceKey: SERVICE_KEY, host: '10.0.0.8', port: 18888,
  });
  await registry.register(instance, new RegisterOptions(CP, false));
  await registry.unregister(instance);

  const registerUrl = new URL(requests[0].url);
  const unregisterUrl = new URL(requests[1].url);
  assert.strictEqual(registerUrl.searchParams.get('groupName'), 'racerpc-it');
  assert.strictEqual(registerUrl.searchParams.get('clusterName'), 'gray');
  assert.strictEqual(unregisterUrl.searchParams.get('groupName'), 'racerpc-it');
  assert.strictEqual(unregisterUrl.searchParams.get('ephemeral'), 'false');
  registry.close();
});

test('nacos keeps ephemeral flags per service key for a shared address', async () => {
  const requests = [];
  const registry = new racerpc.NacosRegistry({
    serverAddr: 'nacos.internal:8848',
    transport: async (request) => {
      requests.push(request);
      return { statusCode: 200, body: 'ok', headers: {} };
    },
  });
  const persistent = new InstanceInfo({
    serviceKey: 'g/persistent.Echo:1.0.0', host: '10.0.0.8', port: 18888,
  });
  const temporary = new InstanceInfo({
    serviceKey: 'g/temporary.Echo:1.0.0', host: '10.0.0.8', port: 18888,
  });

  await registry.register(persistent, new RegisterOptions(CP, false));
  await registry.register(temporary, new RegisterOptions(AP, true));
  await registry.unregister(temporary);
  await registry.unregister(persistent);

  const unregisterFlags = requests
    .filter((request) => request.method === 'DELETE')
    .map((request) => new URL(request.url).searchParams.get('ephemeral'));
  assert.deepStrictEqual(unregisterFlags, ['true', 'false']);
  registry.close();
});

async function waitFor(predicate, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await sleep(5);
  }
}

function sleep(millis) {
  return new Promise((resolve) => setTimeout(resolve, millis));
}
