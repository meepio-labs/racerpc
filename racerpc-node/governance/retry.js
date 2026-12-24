'use strict';

// 重试 / 超时 / 熔断包装器，与 Java ConsumerGovernance、Go InvokeWithGovernance
// 和 Python invoke_with_governance 语义对齐。

const metrics = require('../metrics/metrics.js');
const { CircuitState } = require('./circuitbreaker.js');
const {
  NETWORK, TIMEOUT, CIRCUIT, UNKNOWN, normalize,
} = require('../errcode/errcode.js');

const DEFAULT_SAMPLE_CODES = [NETWORK, TIMEOUT];
const DEFAULT_FALLBACK_CODES = [CIRCUIT, TIMEOUT, NETWORK];

function codeSet(values, defaults = DEFAULT_SAMPLE_CODES) {
  const configured = values instanceof Set ? Array.from(values) : (values || []);
  const codes = configured.length > 0 ? configured : defaults;
  return new Set(codes.map(normalize));
}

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
    this.code = CIRCUIT;
  }
}

class CallOptions {
  constructor(opts) {
    opts = opts || {};
    this.timeoutMs = opts.timeoutMs === undefined ? 3000 : opts.timeoutMs;
    this.retries = Math.max(0, Number(opts.retries) || 0);
    this.retryIntervalMs = Math.max(0, Number(opts.retryIntervalMs) || 0);
    this.idempotent = !!opts.idempotent;
    this.retryOn = codeSet(opts.retryOn);
    this.recordOn = codeSet(opts.recordOn);
    this.fallback = opts.fallback || null;
    this.fallbackOn = codeSet(opts.fallbackOn, DEFAULT_FALLBACK_CODES);
    this.circuitBreaker = opts.circuitBreaker || null;
  }
}

function defaultCallOptions() {
  return new CallOptions({ timeoutMs: 3000, retries: 0 });
}

function errorCode(error) {
  if (error && typeof error.code === 'string') return normalize(error.code);
  return UNKNOWN;
}

function finishCircuit(key, breaker, start, error) {
  if (!breaker) return;
  if (error === null) breaker.onSuccess(key, Date.now() - start);
  else breaker.onError(key, Date.now() - start);
  emitCircuit(key, breaker);
}

function ignoreCircuit(key, breaker) {
  if (!breaker) return;
  breaker.onIgnored(key);
  emitCircuit(key, breaker);
}

const NOT_RECOVERED = Symbol('not recovered');

// 命中 fallbackOn 时执行本地降级；未命中返回哨兵。
async function recover(key, options, cause) {
  if (!options.fallback || !options.fallbackOn.has(errorCode(cause))) {
    return NOT_RECOVERED;
  }
  const reason = errorCode(cause);
  try {
    const value = await options.fallback(key, cause);
    metrics.fallbackDecision(key, reason, 'success');
    return value;
  } catch (error) {
    metrics.fallbackDecision(key, reason, 'failure');
    throw error;
  }
}

// 在底层调用外包超时 + 重试 + 熔断。熔断按逻辑调用准入并记账，
// 重试只对显式幂等且命中 retryOn 的错误生效。
async function invokeWithGovernance(key, opts, call) {
  const options = opts instanceof CallOptions ? opts : new CallOptions(opts);
  const breaker = options.circuitBreaker;
  const attempts = options.idempotent ? options.retries + 1 : 1;
  const deadline = options.timeoutMs > 0 ? Date.now() + options.timeoutMs : null;

  if (deadline !== null && Date.now() >= deadline) {
    const expired = new Error('invoke deadline exceeded');
    const recovered = await recover(key, options, expired);
    if (recovered !== NOT_RECOVERED) return recovered;
    throw new GovernanceError('invoke failed after 0 attempt(s): ' + expired.message, expired);
  }
  if (breaker && !breaker.allowRequest(key)) {
    emitCircuit(key, breaker);
    const openError = new CircuitOpenError(key);
    const recovered = await recover(key, options, openError);
    if (recovered !== NOT_RECOVERED) return recovered;
    throw openError;
  }

  const logicalStart = Date.now();
  let lastError = null;
  let performed = 0;
  for (let attempt = 0; attempt < attempts; attempt++) {
    performed += 1;
    const remaining = deadline === null ? undefined : Math.max(1, deadline - Date.now());
    try {
      const result = await call(remaining);
      finishCircuit(key, breaker, logicalStart, null);
      return result;
    } catch (error) {
      lastError = error;
      if (!options.retryOn.has(errorCode(error))
          || attempt === attempts - 1
          || (deadline !== null && Date.now() >= deadline)) {
        break;
      }
      if (options.retryIntervalMs > 0) {
        const budget = deadline === null ? options.retryIntervalMs
          : Math.min(options.retryIntervalMs, Math.max(0, deadline - Date.now()));
        if (budget > 0) await delay(budget);
      }
    }
  }

  if (lastError === null) lastError = new Error('invoke failed');
  if (options.recordOn.has(errorCode(lastError))) {
    finishCircuit(key, breaker, logicalStart, lastError);
  } else {
    ignoreCircuit(key, breaker);
  }
  const recovered = await recover(key, options, lastError);
  if (recovered !== NOT_RECOVERED) return recovered;
  throw new GovernanceError(
    'invoke failed after ' + performed + ' attempt(s): ' + lastError.message,
    lastError,
  );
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
