'use strict';

const { test } = require('node:test');
const assert = require('node:assert');

const {
  CircuitState,
  SlidingWindowCircuitBreaker,
  TokenBucketRateLimiter,
  CallOptions,
  invokeWithGovernance,
  callWithGovernance,
  GovernanceError,
  CircuitOpenError,
} = require('../governance');
const { RpcError } = require('../client/client.js');

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test('circuit breaker opens on the error rate and recovers through a half-open probe', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 0.05, 4);
  const key = 'default/demo.Echo:1.0.0';

  assert.strictEqual(breaker.state(key), CircuitState.CLOSED);
  breaker.onSuccess(key);
  breaker.onError(key);
  breaker.onError(key);
  assert.strictEqual(breaker.state(key), CircuitState.CLOSED, 'three samples are below min requests');

  breaker.onError(key);
  assert.strictEqual(breaker.state(key), CircuitState.OPEN);
  assert.strictEqual(breaker.allowRequest(key), false);

  await sleep(80);
  assert.strictEqual(breaker.allowRequest(key), true, 'cooldown lets one probe through');
  assert.strictEqual(breaker.state(key), CircuitState.HALF_OPEN);
  assert.strictEqual(breaker.allowRequest(key), false, 'probe in flight blocks other calls');

  breaker.onSuccess(key);
  assert.strictEqual(breaker.state(key), CircuitState.CLOSED);
});

test('circuit breaker reopens when the half-open probe fails', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 0.03, 1);
  breaker.onError('svc');
  assert.strictEqual(breaker.state('svc'), CircuitState.OPEN);

  await sleep(60);
  assert.strictEqual(breaker.allowRequest('svc'), true);
  breaker.onError('svc');
  assert.strictEqual(breaker.state('svc'), CircuitState.OPEN);
  assert.strictEqual(breaker.allowRequest('svc'), false);
});

test('token bucket spends capacity and refills over time', async () => {
  const limiter = new TokenBucketRateLimiter(2, 100);
  assert.strictEqual(limiter.tryAcquire('svc'), true);
  assert.strictEqual(limiter.tryAcquire('svc'), true);
  assert.strictEqual(limiter.tryAcquire('svc'), false);
  assert.strictEqual(limiter.tryAcquire('other'), true, 'keys keep independent buckets');

  await sleep(40);
  assert.strictEqual(limiter.tryAcquire('svc'), true);
});

test('invokeWithGovernance retries a failed attempt and returns the later result', async () => {
  let attempts = 0;
  const result = await invokeWithGovernance('svc', new CallOptions({ retries: 2 }), async () => {
    attempts += 1;
    if (attempts < 3) throw new RpcError('NETWORK', 'reset');
    return 'ok';
  });

  assert.strictEqual(result, 'ok');
  assert.strictEqual(attempts, 3);
});

test('invokeWithGovernance reports the last error after exhausting retries', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 1, 2);
  let attempts = 0;
  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({ retries: 1, circuitBreaker: breaker }), async () => {
      attempts += 1;
      throw new RpcError('TIMEOUT', 'slow');
    }),
    (error) => error instanceof GovernanceError && error.cause instanceof RpcError,
  );
  assert.strictEqual(attempts, 2);
  assert.strictEqual(breaker.state('svc'), CircuitState.OPEN);
});

test('invokeWithGovernance short circuits while the breaker is open', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 5, 1);
  breaker.onError('svc');
  let called = false;

  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({ circuitBreaker: breaker }), async () => {
      called = true;
      return 'ok';
    }),
    (error) => error instanceof CircuitOpenError,
  );
  assert.strictEqual(called, false);
});

test('invokeWithGovernance stops retrying once the overall timeout is spent', async () => {
  let attempts = 0;
  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({ timeoutMs: 10, retries: 5 }), async () => {
      attempts += 1;
      await sleep(40);
      throw new RpcError('TIMEOUT', 'slow');
    }),
    GovernanceError,
  );
  assert.strictEqual(attempts, 1, 'the deadline expired before the first retry');
});

test('callWithGovernance unwraps to the original RpcError and keeps circuit failures distinct', async () => {
  const client = {
    call: async () => { throw new RpcError('LIMIT', 'provider busy'); },
  };
  await assert.rejects(
    callWithGovernance(client, 'svc', 'svc', 'echo', []),
    (error) => error instanceof RpcError && error.code === 'LIMIT',
  );

  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 5, 1);
  breaker.onError('svc');
  await assert.rejects(
    callWithGovernance(client, 'svc', 'svc', 'echo', [], null, new CallOptions({ circuitBreaker: breaker })),
    CircuitOpenError,
  );
});

test('callWithGovernance returns the decoded response on success', async () => {
  const client = { call: async (_serviceKey, _methodName, _args, outCtor) => outCtor };
  const result = await callWithGovernance(client, 'svc', 'svc', 'echo', [], 'Response');
  assert.strictEqual(result, 'Response');
});
