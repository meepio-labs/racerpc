"""重试/超时包装器，与 Go InvokeWithGovernance 语义对齐。

- 熔断：每次尝试前 allow_request，失败/成功驱动状态机；开路时直接抛 CircuitOpenError。
- 重试：失败时按 retries 重试，每次重试都受超时约束。
- 超时：整体调用受 timeout 约束（若设）。
"""
import time

from racerpc.governance.circuitbreaker import CircuitState
from racerpc import metrics as _metrics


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


class CallOptions:
    def __init__(self, timeout=None, retries=0, retry_interval=None, circuit_breaker=None):
        """
        timeout: 单次调用整体超时秒数；None 表示不限
        retries: failover 重试次数（不含首次）；0 = failfast
        retry_interval: 重试间隔秒数
        circuit_breaker: 外部注入熔断器；None 表示不熔断
        """
        self.timeout = timeout
        self.retries = retries
        self.retry_interval = retry_interval
        self.circuit_breaker = circuit_breaker


def default_call_options():
    return CallOptions(timeout=3.0, retries=0)


def invoke_with_governance(key, opts, call):
    """
    在底层调用外包超时 + 重试 + 熔断。
    call: () -> Any，底层一次调用，抛异常视为失败。
    返回 call 的返回值；最终失败抛 GovernanceError。
    """
    cb = opts.circuit_breaker
    attempts = opts.retries + 1
    if attempts < 1:
        attempts = 1

    deadline = None
    if opts.timeout is not None:
        deadline = time.monotonic() + opts.timeout

    last_err = None
    performed = 0
    for i in range(attempts):
        remaining = None
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
        if cb is not None and not cb.allow_request(key):
            _emit_circuit(key, cb)
            raise CircuitOpenError(key)
        start = time.monotonic()
        performed += 1
        try:
            result = call(remaining)
        except Exception as e:
            if cb is not None:
                cb.on_error(key, int((time.monotonic() - start) * 1000))
                _emit_circuit(key, cb)
            last_err = e
            # 超时已到不再重试
            if deadline is not None and time.monotonic() >= deadline:
                break
            if i < attempts - 1 and opts.retry_interval is not None:
                time.sleep(opts.retry_interval)
            continue
        if cb is not None:
            cb.on_success(key, int((time.monotonic() - start) * 1000))
            _emit_circuit(key, cb)
        return result

    if last_err is None:
        last_err = RuntimeError("invoke failed")
    err = GovernanceError("invoke failed after %d attempt(s): %s" % (performed, last_err))
    err.__cause__ = last_err
    raise err
