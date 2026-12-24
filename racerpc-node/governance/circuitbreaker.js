'use strict';

// 滑动窗口熔断器，与 Java SlidingWindowCircuitBreaker、Go 与 Python 实现语义一致。
// 统计窗口内错误率，超过阈值进入 OPEN；冷却后进入 HALF_OPEN 放行一次探测，
// 探测成功恢复 CLOSED，失败重回 OPEN。

const CircuitState = Object.freeze({
  CLOSED: 'CLOSED',
  OPEN: 'OPEN',
  HALF_OPEN: 'HALF_OPEN',
});

class SlidingWindowCircuitBreaker {
  constructor(errorRateThreshold, windowSize, cooldown, minRequests) {
    if (!(errorRateThreshold > 0 && errorRateThreshold <= 1)) {
      throw new RangeError('circuit breaker error rate threshold must be in (0, 1]');
    }
    if (!(windowSize > 0)) throw new RangeError('circuit breaker window size must be positive');
    if (!(cooldown > 0)) throw new RangeError('circuit breaker cooldown must be positive');
    if (!(minRequests >= 1)) throw new RangeError('circuit breaker min requests must be at least 1');
    this.errorRateThreshold = errorRateThreshold;
    this.windowSize = windowSize; // 秒
    this.cooldown = cooldown; // 秒
    this.minRequests = minRequests;
    this._states = new Map();
  }

  _stateOf(key) {
    let state = this._states.get(key);
    if (!state) {
      state = { state: CircuitState.CLOSED, total: 0, errors: 0, windowStart: now(), openedAt: 0 };
      this._states.set(key, state);
    }
    return state;
  }

  allowRequest(key) {
    const state = this._stateOf(key);
    if (state.state === CircuitState.OPEN) {
      if (now() - state.openedAt >= this.cooldown) {
        state.state = CircuitState.HALF_OPEN;
        return true;
      }
      return false;
    }
    if (state.state === CircuitState.HALF_OPEN) {
      return false; // 探测请求在途，拒绝其他请求
    }
    return true;
  }

  onSuccess(key) {
    const state = this._stateOf(key);
    if (state.state === CircuitState.HALF_OPEN) {
      state.state = CircuitState.CLOSED;
      this._reset(state);
      return;
    }
    this._record(state, true);
  }

  onError(key) {
    const state = this._stateOf(key);
    if (state.state === CircuitState.HALF_OPEN) {
      state.state = CircuitState.OPEN;
      state.openedAt = now();
      return;
    }
    this._record(state, false);
    if (state.total >= this.minRequests && state.errors / state.total >= this.errorRateThreshold) {
      state.state = CircuitState.OPEN;
      state.openedAt = now();
    }
  }

  // 完成一次不进入错误率样本的调用。半开探测遇到这类错误时回到 OPEN，
  // 但保留 openedAt，让已达到冷却时间的下一次调用可以继续探测。
  onIgnored(key) {
    const state = this._stateOf(key);
    if (state.state === CircuitState.HALF_OPEN) {
      state.state = CircuitState.OPEN;
    }
  }

  state(key) {
    return this._stateOf(key).state;
  }

  _record(state, success) {
    if (now() - state.windowStart >= this.windowSize) {
      this._reset(state);
    }
    state.total += 1;
    if (!success) state.errors += 1;
  }

  _reset(state) {
    state.total = 0;
    state.errors = 0;
    state.windowStart = now();
  }
}

// 秒级单调时间。Date.now 可能被系统时间调整影响，改用进程启动后的高精度时间。
function now() {
  return Number(process.hrtime.bigint()) / 1e9;
}

module.exports = { CircuitState, SlidingWindowCircuitBreaker };
