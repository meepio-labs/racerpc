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
const { Client, RpcError } = require('../client/client.js');
const { Server } = require('../server/server.js');
const path = require('node:path');
const protobuf = require('protobufjs');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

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

test('an ignored half-open result preserves the elapsed cooldown', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 0.03, 1);
  breaker.onError('svc');
  await sleep(60);
  assert.strictEqual(breaker.allowRequest('svc'), true);
  breaker.onIgnored('svc');
  assert.strictEqual(breaker.state('svc'), CircuitState.OPEN);
  assert.strictEqual(breaker.allowRequest('svc'), true, 'another probe may enter immediately');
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
  const result = await invokeWithGovernance('svc', new CallOptions({ retries: 2, idempotent: true }), async () => {
    attempts += 1;
    if (attempts < 3) throw new RpcError('NETWORK', 'reset');
    return 'ok';
  });

  assert.strictEqual(result, 'ok');
  assert.strictEqual(attempts, 3);
});

test('invokeWithGovernance reports the last error after exhausting retries', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 1, 1);
  let attempts = 0;
  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({ retries: 1, idempotent: true, circuitBreaker: breaker }), async () => {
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
    invokeWithGovernance('svc', new CallOptions({ timeoutMs: 10, retries: 5, idempotent: true }), async () => {
      attempts += 1;
      await sleep(40);
      throw new RpcError('TIMEOUT', 'slow');
    }),
    GovernanceError,
  );
  assert.strictEqual(attempts, 1, 'the deadline expired before the first retry');
});

test('retries require an idempotent call and a retryable transport code', async () => {
  let nonIdempotentAttempts = 0;
  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({ retries: 3 }), async () => {
      nonIdempotentAttempts += 1;
      throw new RpcError('NETWORK', 'reset');
    }),
    GovernanceError,
  );
  assert.strictEqual(nonIdempotentAttempts, 1);

  let businessAttempts = 0;
  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({
      retries: 3,
      idempotent: true,
    }), async () => {
      businessAttempts += 1;
      throw new RpcError('BAD_REQUEST', 'invalid request');
    }),
    GovernanceError,
  );
  assert.strictEqual(businessAttempts, 1);
});

test('the circuit breaker records one sample per logical call', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 5, 2);
  let attempts = 0;
  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({
      retries: 2,
      idempotent: true,
      circuitBreaker: breaker,
    }), async () => {
      attempts += 1;
      throw new RpcError('NETWORK', 'reset');
    }),
    GovernanceError,
  );
  assert.strictEqual(attempts, 3);
  assert.strictEqual(breaker.state('svc'), CircuitState.CLOSED,
    'three attempts of one logical call must not become three samples');
});

test('the circuit breaker samples only configured final errors', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 5, 1);
  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({ circuitBreaker: breaker }), async () => {
      throw new RpcError('BAD_REQUEST', 'invalid request');
    }),
    GovernanceError,
  );
  assert.strictEqual(breaker.state('svc'), CircuitState.CLOSED,
    'an unconfigured final error must remain outside circuit samples');

  await assert.rejects(
    invokeWithGovernance('svc', new CallOptions({
      circuitBreaker: breaker,
      recordOn: ['LIMIT'],
    }), async () => {
      throw new RpcError('LIMIT', 'provider busy');
    }),
    GovernanceError,
  );
  assert.strictEqual(breaker.state('svc'), CircuitState.OPEN,
    'an explicitly configured final error should open the circuit');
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

test('invokeWithGovernance passes the remaining deadline budget to every attempt', async () => {
  const budgets = [];
  const result = await invokeWithGovernance('svc', new CallOptions({ timeoutMs: 2000, retries: 1, idempotent: true }), async (remainingMs) => {
    budgets.push(remainingMs);
    if (budgets.length === 1) throw new RpcError('NETWORK', 'reset');
    return 'ok';
  });

  assert.strictEqual(result, 'ok');
  assert.strictEqual(budgets.length, 2);
  assert.ok(budgets[0] > 0 && budgets[0] <= 2000, 'first attempt receives the overall budget');
  assert.ok(budgets[1] > 0 && budgets[1] <= budgets[0], 'the retry only receives what is left');
});

test('callWithGovernance caps a slow handler with the overall timeout across retries', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'slow', async (_paramTypes, paramBytes) => {
    await sleep(300);
    const req = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: req.message, from: 'node-slow' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port]);
  try {
    const started = Date.now();
    await assert.rejects(
      callWithGovernance(c, SERVICE_KEY, SERVICE_KEY, 'slow',
        [EchoReq.create({ message: 'x' })], EchoResp,
        new CallOptions({ timeoutMs: 150, retries: 5, idempotent: true })),
      (error) => error instanceof RpcError && error.code === 'TIMEOUT',
    );
    const elapsed = Date.now() - started;
    assert.ok(elapsed < 700, 'overall timeout bounds all attempts, elapsed=' + elapsed);
  } finally {
    c.close();
    srv.stop();
  }
});

test('fallback recovers default errors and records the circuit failure first', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 5, 1);
  const reasons = [];
  const opts = new CallOptions({
    timeoutMs: 1000,
    circuitBreaker: breaker,
    fallback: async (_key, cause) => {
      reasons.push(cause.code);
      return 'cached';
    },
  });

  const result = await invokeWithGovernance('svc', opts, async () => {
    throw new RpcError('TIMEOUT', 'slow');
  });
  assert.strictEqual(result, 'cached');
  assert.deepStrictEqual(reasons, ['TIMEOUT']);
  assert.strictEqual(breaker.state('svc'), CircuitState.OPEN,
    'the original failure must be sampled before fallback runs');
});

test('fallback skips business errors by default', async () => {
  let fallbackCalls = 0;
  const opts = new CallOptions({
    timeoutMs: 1000,
    fallback: async () => {
      fallbackCalls += 1;
      return 'cached';
    },
  });

  await assert.rejects(
    invokeWithGovernance('svc', opts, async () => {
      throw new RpcError('BAD_REQUEST', 'invalid');
    }),
    GovernanceError,
  );
  assert.strictEqual(fallbackCalls, 0);
});

test('an open circuit recovers locally without a wire call', async () => {
  const breaker = new SlidingWindowCircuitBreaker(0.5, 10, 5, 1);
  breaker.onError('svc');
  let calls = 0;
  const reasons = [];
  const opts = new CallOptions({
    timeoutMs: 1000,
    circuitBreaker: breaker,
    fallback: async (_key, cause) => {
      reasons.push(cause.code);
      return 'local';
    },
  });

  const result = await invokeWithGovernance('svc', opts, async () => {
    calls += 1;
    return 'remote';
  });
  assert.strictEqual(result, 'local');
  assert.strictEqual(calls, 0);
  assert.deepStrictEqual(reasons, ['CIRCUIT']);
});

test('a failing fallback propagates its own error unchanged', async () => {
  const sentinel = new Error('cache unavailable');
  const opts = new CallOptions({
    timeoutMs: 1000,
    fallback: async () => {
      throw sentinel;
    },
  });

  await assert.rejects(
    invokeWithGovernance('svc', opts, async () => {
      throw new RpcError('NETWORK', 'reset');
    }),
    (error) => error === sentinel,
  );
});

test('fallbackOn overrides the default error codes', async () => {
  let fallbackCalls = 0;
  const opts = new CallOptions({
    timeoutMs: 1000,
    fallbackOn: ['LIMIT'],
    fallback: async () => {
      fallbackCalls += 1;
      return 'throttled';
    },
  });

  await assert.rejects(
    invokeWithGovernance('svc', opts, async () => {
      throw new RpcError('NETWORK', 'reset');
    }),
    GovernanceError,
  );
  assert.strictEqual(fallbackCalls, 0);

  const result = await invokeWithGovernance('svc', opts, async () => {
    throw new RpcError('LIMIT', 'provider busy');
  });
  assert.strictEqual(result, 'throttled');
  assert.strictEqual(fallbackCalls, 1);
});

test('callWithGovernance returns a local fallback result', async () => {
  const client = {
    call: async () => {
      throw new RpcError('TIMEOUT', 'slow');
    },
  };
  const opts = new CallOptions({
    timeoutMs: 1000,
    fallback: async () => ({ message: 'cached' }),
  });
  const result = await callWithGovernance(
    client, 'svc', 'svc', 'echo', [], null, opts);
  assert.deepStrictEqual(result, { message: 'cached' });
});
