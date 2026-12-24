'use strict';

const { test } = require('node:test');
const assert = require('node:assert');

const racerpc = require('../index.js');
const {
  InstanceInfo, RegisterOptions,
} = require('../registry/registry.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

function fakeConsul() {
  const state = {
    requests: [],
    services: new Map(),
    healthy: new Map(),
    checks: 0,
  };
  const transport = async (request) => {
    state.requests.push(request);
    const url = new URL(request.url);
    const body = request.body ? JSON.parse(request.body) : null;
    if (request.method === 'PUT' && url.pathname === '/v1/agent/service/register') {
      state.services.set(body.ID, body);
      return { statusCode: 200, body: '', headers: {} };
    }
    if (request.method === 'PUT' && url.pathname.startsWith('/v1/agent/service/deregister/')) {
      state.services.delete(decodeURIComponent(url.pathname.split('/').pop()));
      return { statusCode: 200, body: '', headers: {} };
    }
    if (request.method === 'PUT' && url.pathname.startsWith('/v1/agent/check/pass/')) {
      state.checks += 1;
      return { statusCode: 200, body: '', headers: {} };
    }
    if (request.method === 'GET' && url.pathname.startsWith('/v1/health/service/')) {
      const name = decodeURIComponent(url.pathname.split('/').pop());
      const entries = state.healthy.get(name) || [];
      return { statusCode: 200, body: JSON.stringify(entries), headers: {} };
    }
    return { statusCode: 404, body: 'not found', headers: {} };
  };
  return { state, transport };
}

function healthEntry(serviceKey, host, port, options) {
  options = options || {};
  return {
    Node: { Address: host },
    Service: {
      Address: options.serviceAddress === undefined ? host : options.serviceAddress,
      Port: port,
      Meta: Object.assign({
        serviceKey,
        transportType: options.transportType || 'native',
      }, options.metadata || {}),
      Weights: { Passing: options.passing === undefined ? 1 : options.passing },
    },
  };
}

test('consul registry is exported from the public entry', () => {
  assert.strictEqual(racerpc.ConsulRegistry, racerpc.ConsulRegistry);
  assert.strictEqual(typeof racerpc.ConsulRegistry, 'function');
});

test('consul register sends TTL check, tags and auth headers', async () => {
  const { state, transport } = fakeConsul();
  const registry = new racerpc.ConsulRegistry({
    address: 'consul.internal:8500',
    namespace: 'gray',
    username: 'ops',
    password: 'secret',
    token: 'token-1',
    ttlSeconds: 15,
    transport,
  });
  await registry.register(new InstanceInfo({
    serviceKey: SERVICE_KEY,
    host: '10.0.0.8',
    port: 18888,
    weight: 2,
    transportType: 'native',
    metadata: { zone: 'az1' },
  }));

  assert.strictEqual(state.services.size, 1);
  const registration = state.services.values().next().value;
  assert.match(registration.ID, /^racerpc-[0-9a-f]{32}-10\.0\.0\.8-18888$/);
  assert.match(registration.Name, /^racerpc-[0-9a-f]{32}$/);
  assert.deepStrictEqual(registration.Tags, [
    'racerpc', 'serviceKey=' + SERVICE_KEY, 'transportType=native',
  ]);
  assert.deepStrictEqual(registration.Meta, {
    serviceKey: SERVICE_KEY, weight: '2', transportType: 'native', zone: 'az1',
  });
  assert.deepStrictEqual(registration.Weights, { Passing: 2 });
  assert.deepStrictEqual(registration.Check, {
    TTL: '15s', Status: 'passing', DeregisterCriticalServiceAfter: '60s',
  });

  const request = state.requests[0];
  assert.strictEqual(request.method, 'PUT');
  assert.strictEqual(new URL(request.url).origin, 'http://consul.internal:8500');
  assert.strictEqual(request.headers['X-Consul-Token'], 'token-1');
  assert.strictEqual(request.headers.Authorization,
    'Basic ' + Buffer.from('ops:secret').toString('base64'));
  await registry.close();
});

test('consul ephemeral registration keeps TTL alive and deregisters on close', async () => {
  const { state, transport } = fakeConsul();
  const registry = new racerpc.ConsulRegistry({
    address: 'consul.internal:8500', ttlSeconds: 1, transport,
  });
  await registry.register(new InstanceInfo({
    serviceKey: SERVICE_KEY, host: '10.0.0.9', port: 18888,
  }));
  await new Promise((resolve) => setTimeout(resolve, 500));
  assert.ok(state.checks > 0, 'expected TTL keepalive calls');
  assert.strictEqual(state.services.size, 1);

  await registry.close();
  assert.strictEqual(state.services.size, 0);
  const checksAfterClose = state.checks;
  await new Promise((resolve) => setTimeout(resolve, 400));
  assert.strictEqual(state.checks, checksAfterClose);
});

test('consul persistent registration skips TTL check', async () => {
  const { state, transport } = fakeConsul();
  const registry = new racerpc.ConsulRegistry({
    address: 'consul.internal:8500', ttlSeconds: 1, transport,
  });
  await registry.register(new InstanceInfo({
    serviceKey: SERVICE_KEY, host: '10.0.0.10', port: 18888,
  }), new RegisterOptions(racerpc.CP, false));
  const registration = state.services.values().next().value;
  assert.strictEqual(registration.Check, undefined);
  await new Promise((resolve) => setTimeout(resolve, 450));
  assert.strictEqual(state.checks, 0);
  await registry.close();
});

test('consul list converts health entries, dedupes and falls back to cache', async () => {
  const { state, transport } = fakeConsul();
  const registry = new racerpc.ConsulRegistry({
    address: 'http://consul.internal:8500', transport,
  });
  const name = registry._serviceName(SERVICE_KEY);
  state.healthy.set(name, [
    healthEntry(SERVICE_KEY, '10.0.0.12', 18889, { metadata: { weight: '3' } }),
    healthEntry(SERVICE_KEY, '10.0.0.11', 18888, { passing: 2 }),
    healthEntry(SERVICE_KEY, '10.0.0.11', 18888, { passing: 2 }),
    { Node: { Address: '10.0.0.13' }, Service: { Address: '', Port: 18890, Meta: {} } },
  ]);

  const instances = await registry.list(SERVICE_KEY);
  assert.deepStrictEqual(instances.map((item) => item.address()),
    ['10.0.0.11:18888', '10.0.0.12:18889', '10.0.0.13:18890']);
  assert.strictEqual(instances[0].weight, 2);
  assert.strictEqual(instances[1].weight, 3);
  assert.strictEqual(instances[1].transportType, 'native');

  registry._transport = async () => { throw new Error('consul down'); };
  const cached = await registry.list(SERVICE_KEY);
  assert.deepStrictEqual(cached.map((item) => item.address()), instances.map((item) => item.address()));
  await registry.close();
});

test('consul subscribe notifies on change and stops after unsubscribe', async () => {
  const { state, transport } = fakeConsul();
  const registry = new racerpc.ConsulRegistry({
    address: 'consul.internal:8500', pollIntervalMs: 200, transport,
  });
  const name = registry._serviceName(SERVICE_KEY);
  state.healthy.set(name, [healthEntry(SERVICE_KEY, '10.0.0.11', 18888)]);

  const notifications = [];
  await registry.subscribe(SERVICE_KEY, undefined,
    (serviceKey, instances) => notifications.push(instances.map((item) => item.address())));
  assert.deepStrictEqual(notifications, [['10.0.0.11:18888']]);

  state.healthy.set(name, [
    healthEntry(SERVICE_KEY, '10.0.0.11', 18888),
    healthEntry(SERVICE_KEY, '10.0.0.12', 18888),
  ]);
  await new Promise((resolve) => setTimeout(resolve, 450));
  assert.deepStrictEqual(notifications[1], ['10.0.0.11:18888', '10.0.0.12:18888']);

  registry.unsubscribe(SERVICE_KEY);
  const seen = notifications.length;
  state.healthy.set(name, [healthEntry(SERVICE_KEY, '10.0.0.11', 18888)]);
  await new Promise((resolve) => setTimeout(resolve, 450));
  assert.strictEqual(notifications.length, seen);
  await registry.close();
});

test('consul multicast shares one poller and unsubscribes listeners independently', async () => {
  const { state, transport } = fakeConsul();
  const registry = new racerpc.ConsulRegistry({
    address: 'consul.internal:8500', pollIntervalMs: 200, transport,
  });
  const name = registry._serviceName(SERVICE_KEY);
  state.healthy.set(name, [healthEntry(SERVICE_KEY, '10.0.0.11', 18888)]);
  const healthCalls = () => state.requests.filter((request) =>
    request.method === 'GET' &&
    new URL(request.url).pathname.startsWith('/v1/health/service/')).length;

  const first = [];
  const second = [];
  const firstListener = (serviceKey, instances) =>
    first.push(instances.map((item) => item.address()));
  const secondListener = (serviceKey, instances) =>
    second.push(instances.map((item) => item.address()));

  await registry.subscribe(SERVICE_KEY, undefined, firstListener);
  assert.deepStrictEqual(first, [['10.0.0.11:18888']]);
  const callsAfterFirst = healthCalls();

  await registry.subscribe(SERVICE_KEY, undefined, secondListener);
  assert.deepStrictEqual(second, [['10.0.0.11:18888']],
    'late listener should receive the latest snapshot immediately');
  assert.strictEqual(healthCalls(), callsAfterFirst,
    'joining listener must reuse the existing poller');
  assert.strictEqual(registry._subscriptions.size, 1);
  assert.strictEqual(registry._subscriptions.get(SERVICE_KEY).group.size, 2);

  state.healthy.set(name, [
    healthEntry(SERVICE_KEY, '10.0.0.11', 18888),
    healthEntry(SERVICE_KEY, '10.0.0.12', 18888),
  ]);
  await waitFor(() => first.length === 2 && second.length === 2);
  assert.deepStrictEqual(first[1], ['10.0.0.11:18888', '10.0.0.12:18888']);
  assert.deepStrictEqual(second[1], ['10.0.0.11:18888', '10.0.0.12:18888']);

  assert.strictEqual(registry.unsubscribeListener(SERVICE_KEY, firstListener), true);
  assert.strictEqual(registry._subscriptions.has(SERVICE_KEY), true);
  state.healthy.set(name, [healthEntry(SERVICE_KEY, '10.0.0.13', 18888)]);
  await waitFor(() => second.length === 3);
  assert.strictEqual(first.length, 2, 'removed listener must stop receiving updates');
  assert.deepStrictEqual(second[2], ['10.0.0.13:18888']);

  assert.strictEqual(registry.unsubscribeListener(SERVICE_KEY, secondListener), true);
  assert.strictEqual(registry._subscriptions.has(SERVICE_KEY), false);
  const callsAtStop = healthCalls();
  state.healthy.set(name, [healthEntry(SERVICE_KEY, '10.0.0.14', 18888)]);
  await sleep(450);
  assert.strictEqual(healthCalls(), callsAtStop,
    'last listener removal must stop the poller');
  assert.strictEqual(second.length, 3);
  await registry.close();
});

test('consul service name is hashed and id is sanitized', () => {
  const registry = new racerpc.ConsulRegistry({ address: 'consul.internal:8500', transport: async () => ({ statusCode: 200, body: '[]', headers: {} }) });
  const name = registry._serviceName(SERVICE_KEY);
  assert.match(name, /^racerpc-[0-9a-f]{32}$/);
  assert.strictEqual(registry._serviceName(SERVICE_KEY), name);
  assert.notStrictEqual(
    new racerpc.ConsulRegistry({ address: 'consul.internal:8500', namespace: 'gray' })
      ._serviceName(SERVICE_KEY),
    name);
  assert.strictEqual(registry._serviceId(new InstanceInfo({
    serviceKey: SERVICE_KEY, host: '10.0.0.8', port: 18888,
  })), name + '-10.0.0.8-18888');
  assert.strictEqual(registry._serviceId(new InstanceInfo({
    serviceKey: SERVICE_KEY, host: 'host:with/slash', port: 18888,
  })), name + '-host_with_slash-18888');
});

test('consul rejects missing address and closed registry', async () => {
  assert.throws(() => new racerpc.ConsulRegistry({}), /consul address is required/);
  const { transport } = fakeConsul();
  const registry = new racerpc.ConsulRegistry({ address: 'consul.internal:8500', transport });
  await registry.close();
  await assert.rejects(() => registry.list(SERVICE_KEY), /consul registry closed/);
  assert.throws(() => registry.subscribe(SERVICE_KEY, undefined, () => {}),
    /consul registry closed/);
});

async function waitFor(predicate, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await sleep(10);
  }
}

function sleep(millis) {
  return new Promise((resolve) => setTimeout(resolve, millis));
}
