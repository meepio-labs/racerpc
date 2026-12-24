'use strict';

// 重试 / 超时 / 熔断包装器，与 Go InvokeWithGovernance 和 Python invoke_with_governance 语义对齐。

const metrics = require('../metrics/metrics.js');
const { CircuitState } = require('./circuitbreaker.js');

class GovernanceError extends Error {
  constructor(message, cause) {
    super(message);
    this.name = 'GovernanceError';
    this.cause = cause;
  }
}

class CircuitOpenError extends GovernanceError {
  constructor(key) {
    super('circuit open for ' + key);
    this.name = 'CircuitOpenError';
    this.key = key;
  }
}

class CallOptions {
  constructor(opts) {
    opts = opts || {};
    this.timeoutMs = opts.timeoutMs === undefined ? 3000 : opts.timeoutMs;
    this.retries = Math.max(0, Number(opts.retries) || 0);
    this.retryIntervalMs = Math.max(0, Number(opts.retryIntervalMs) || 0);
    this.circuitBreaker = opts.circuitBreaker || null;
  }
}

function defaultCallOptions() {
  return new CallOptions({ timeoutMs: 3000, retries: 0 });
}

// 在底层调用外包超时 + 重试 + 熔断。
// call 是一次底层调用，返回 Promise；失败视为本次尝试失败。
async function invokeWithGovernance(key, opts, call) {
  const options = opts instanceof CallOptions ? opts : new CallOptions(opts);
  const breaker = options.circuitBreaker;
  const attempts = Math.max(1, options.retries + 1);
  const deadline = options.timeoutMs > 0 ? Date.now() + options.timeoutMs : null;
  let lastError = null;
  let performed = 0;

  for (let attempt = 0; attempt < attempts; attempt++) {
    if (deadline !== null && Date.now() >= deadline) break;
    if (breaker && !breaker.allowRequest(key)) {
      emitCircuit(key, breaker);
      throw new CircuitOpenError(key);
    }
    const start = Date.now();
    performed += 1;
    // 把剩余预算交给底层调用，单次尝试不会越过整体 deadline。
    const remaining = deadline === null ? undefined : Math.max(1, deadline - Date.now());
    try {
      const result = await call(remaining);
      if (breaker) {
        breaker.onSuccess(key, Date.now() - start);
        emitCircuit(key, breaker);
      }
      return result;
    } catch (error) {
      if (breaker) {
        breaker.onError(key, Date.now() - start);
        emitCircuit(key, breaker);
      }
      lastError = error;
      if (deadline !== null && Date.now() >= deadline) break;
      if (attempt < attempts - 1 && options.retryIntervalMs > 0) {
        await delay(options.retryIntervalMs);
        if (deadline !== null && Date.now() >= deadline) break;
      }
    }
  }

  if (lastError === null) lastError = new Error('invoke failed');
  throw new GovernanceError('invoke failed after ' + performed + ' attempt(s): ' + lastError.message, lastError);
}

function emitCircuit(key, breaker) {
  try {
    const state = breaker.state(key);
    metrics.circuitState(key, state === CircuitState.OPEN ? 'open'
      : state === CircuitState.HALF_OPEN ? 'half_open' : 'closed');
  } catch (_) {
    // 指标不可用时不影响调用
  }
}

function delay(millis) {
  return new Promise((resolve) => setTimeout(resolve, millis));
}

module.exports = {
  CallOptions,
  defaultCallOptions,
  invokeWithGovernance,
  GovernanceError,
  CircuitOpenError,
};
