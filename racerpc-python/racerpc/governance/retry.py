"""重试/超时包装器，与 Java ConsumerGovernance、Go InvokeWithGovernance
和 Node invokeWithGovernance 语义对齐。

- 熔断：每次逻辑调用准入一次，结束后至多记录一个样本；开路时直接短路。
- 重试：仅幂等调用且错误码在 retry_on 中时重试，每次尝试共用同一超时预算。
- 超时：整体调用受 timeout 约束（若设）。
- 降级：最终错误码在 fallback_on 中时执行 fallback，熔断样本先于降级记录。
"""
import time

from racerpc import errcode
from racerpc import metrics as _metrics
from racerpc.governance.circuitbreaker import CircuitState

DEFAULT_SAMPLE_CODES = frozenset((errcode.NETWORK, errcode.TIMEOUT))
DEFAULT_FALLBACK_CODES = frozenset(
    (errcode.CIRCUIT, errcode.TIMEOUT, errcode.NETWORK))


def _code_set(values, defaults=DEFAULT_SAMPLE_CODES):
    configured = tuple(values or ())
    return frozenset(errcode.normalize(code)
                     for code in (configured or defaults))


def _emit_circuit(key, cb):
    try:
        st = cb.state(key)
        name = "closed"
        if st == CircuitState.OPEN:
            name = "open"
        elif st == CircuitState.HALF_OPEN:
            name = "half_open"
        _metrics.circuit_state(key, name)
    except Exception:
        pass


class GovernanceError(Exception):
    pass


class CircuitOpenError(GovernanceError):
    def __init__(self, key):
        super().__init__("circuit open for " + key)
        self.key = key
        self.code = errcode.CIRCUIT


class CallOptions:
    def __init__(self, timeout=None, retries=0, retry_interval=None,
                 circuit_breaker=None, idempotent=False,
                 retry_on=None, record_on=None,
                 fallback=None, fallback_on=None):
        """
        timeout: 单次逻辑调用整体超时秒数；None 表示不限
        retries: failover 重试次数（不含首次）；仅 idempotent=True 时生效
        retry_interval: 重试间隔秒数，等待时间也消耗整体预算
        circuit_breaker: 外部注入熔断器；None 表示不熔断
        idempotent: 是否允许重试，默认 False
        retry_on: 可重试错误码；None 使用 NETWORK、TIMEOUT
        record_on: 计入熔断错误率的最终错误码；None 使用 NETWORK、TIMEOUT
        fallback: 本地降级回调 (key, cause) -> 结果；None 表示不降级
        fallback_on: 触发降级的错误码；None 使用 CIRCUIT、TIMEOUT、NETWORK
        """
        self.timeout = timeout
        self.retries = max(0, int(retries or 0))
        self.retry_interval = retry_interval
        self.circuit_breaker = circuit_breaker
        self.idempotent = bool(idempotent)
        self.retry_on = _code_set(retry_on)
        self.record_on = _code_set(record_on)
        self.fallback = fallback
        self.fallback_on = _code_set(fallback_on, DEFAULT_FALLBACK_CODES)


def default_call_options():
    return CallOptions(timeout=3.0, retries=0)


def _error_code(error):
    if isinstance(error, TimeoutError):
        return errcode.TIMEOUT
    code = getattr(error, "code", None)
    if isinstance(code, str) and code:
        return errcode.normalize(code)
    return errcode.UNKNOWN


def _finish_circuit(key, cb, start, error):
    if cb is None:
        return
    cost_ms = int((time.monotonic() - start) * 1000)
    if error is None:
        cb.on_success(key, cost_ms)
    else:
        cb.on_error(key, cost_ms)
    _emit_circuit(key, cb)


def _ignore_circuit(key, cb):
    if cb is None:
        return
    cb.on_ignored(key)
    _emit_circuit(key, cb)


_NOT_RECOVERED = object()


def _recover(key, opts, cause):
    """命中 fallback_on 时执行本地降级；未命中返回哨兵。"""
    if opts.fallback is None or _error_code(cause) not in opts.fallback_on:
        return _NOT_RECOVERED
    reason = _error_code(cause)
    try:
        value = opts.fallback(key, cause)
    except Exception:
        _metrics.fallback_decision(key, reason, "failure")
        raise
    _metrics.fallback_decision(key, reason, "success")
    return value


def invoke_with_governance(key, opts, call):
    """在底层调用外包超时、重试和熔断。

    call: (remaining_timeout) -> Any；抛异常视为本次尝试失败。
    返回 call 的返回值；最终失败抛 GovernanceError。
    """
    cb = opts.circuit_breaker
    attempts = opts.retries + 1 if opts.idempotent else 1

    deadline = None
    if opts.timeout is not None:
        deadline = time.monotonic() + opts.timeout
        if deadline <= time.monotonic():
            expired = TimeoutError("invoke deadline exceeded")
            recovered = _recover(key, opts, expired)
            if recovered is not _NOT_RECOVERED:
                return recovered
            err = GovernanceError(
                "invoke failed after 0 attempt(s): %s" % expired)
            err.__cause__ = expired
            raise err

    if cb is not None and not cb.allow_request(key):
        _emit_circuit(key, cb)
        open_error = CircuitOpenError(key)
        recovered = _recover(key, opts, open_error)
        if recovered is not _NOT_RECOVERED:
            return recovered
        raise open_error

    logical_start = time.monotonic()
    last_err = None
    performed = 0
    for attempt in range(attempts):
        remaining = None
        if deadline is not None:
            remaining = max(0.001, deadline - time.monotonic())
        performed += 1
        try:
            result = call(remaining)
        except Exception as e:
            last_err = e
            if (attempt == attempts - 1
                    or _error_code(e) not in opts.retry_on
                    or (deadline is not None
                        and time.monotonic() >= deadline)):
                break
            if opts.retry_interval and opts.retry_interval > 0:
                wait = opts.retry_interval
                if deadline is not None:
                    wait = min(wait, max(0, deadline - time.monotonic()))
                if wait > 0:
                    time.sleep(wait)
            continue
        _finish_circuit(key, cb, logical_start, None)
        return result

    if last_err is None:
        last_err = RuntimeError("invoke failed")
    if _error_code(last_err) in opts.record_on:
        _finish_circuit(key, cb, logical_start, last_err)
    else:
        _ignore_circuit(key, cb)
    recovered = _recover(key, opts, last_err)
    if recovered is not _NOT_RECOVERED:
        return recovered
    err = GovernanceError(
        "invoke failed after %d attempt(s): %s" % (performed, last_err))
    err.__cause__ = last_err
    raise err
