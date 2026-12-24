"""滑动窗口熔断器，与 Java SlidingWindowCircuitBreaker / Go SlidingWindowCircuitBreaker 语义一致。

统计窗口内错误率，超阈值进 OPEN；冷却后进 HALF_OPEN 放行探测，
探测成功恢复 CLOSED，失败重回 OPEN。
"""
import threading
import time


class CircuitState:
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


# 别名，便于 from circuitbreaker import STATE_CLOSED
STATE_CLOSED = CircuitState.CLOSED
STATE_OPEN = CircuitState.OPEN
STATE_HALF_OPEN = CircuitState.HALF_OPEN


class _CBState:
    __slots__ = ("mu", "state", "total", "errors", "window_start", "opened_at")

    def __init__(self):
        self.mu = threading.Lock()
        self.state = CircuitState.CLOSED
        self.total = 0
        self.errors = 0
        self.window_start = time.monotonic()
        self.opened_at = 0.0


class SlidingWindowCircuitBreaker:
    def __init__(self, error_rate_threshold, window_size, cooldown, min_requests):
        """
        error_rate_threshold: 错误率阈值，如 0.5
        window_size: 统计窗口秒数
        cooldown: OPEN 后冷却秒数
        min_requests: 窗口内最少请求数才计算错误率
        """
        self.error_rate_threshold = error_rate_threshold
        self.window_size = window_size
        self.cooldown = cooldown
        self.min_requests = min_requests
        self._states = {}
        self._lock = threading.Lock()

    def _state_of(self, key):
        with self._lock:
            s = self._states.get(key)
            if s is None:
                s = _CBState()
                self._states[key] = s
            return s

    def allow_request(self, key):
        s = self._state_of(key)
        with s.mu:
            if s.state == CircuitState.OPEN:
                if (time.monotonic() - s.opened_at) >= self.cooldown:
                    s.state = CircuitState.HALF_OPEN
                    return True
                return False
            if s.state == CircuitState.HALF_OPEN:
                return False  # 探测请求在途，拒绝其他
            return True

    def on_success(self, key, cost_ms=0):
        s = self._state_of(key)
        with s.mu:
            if s.state == CircuitState.HALF_OPEN:
                s.state = CircuitState.CLOSED
                self._reset_locked(s)
                return
            self._record_locked(s, True)

    def on_error(self, key, cost_ms=0):
        s = self._state_of(key)
        with s.mu:
            if s.state == CircuitState.HALF_OPEN:
                s.state = CircuitState.OPEN
                s.opened_at = time.monotonic()
                return
            self._record_locked(s, False)
            if s.total >= self.min_requests and \
                    (float(s.errors) / float(s.total)) >= self.error_rate_threshold:
                s.state = CircuitState.OPEN
                s.opened_at = time.monotonic()

    def on_ignored(self, key):
        """完成一次不进入错误率样本的调用。

        半开探测遇到这类错误时回到 OPEN，但保留 opened_at，让已达到
        冷却时间的下一次调用可以继续探测。
        """
        s = self._state_of(key)
        with s.mu:
            if s.state == CircuitState.HALF_OPEN:
                s.state = CircuitState.OPEN

    def state(self, key):
        s = self._state_of(key)
        with s.mu:
            return s.state

    def _record_locked(self, s, success):
        if (time.monotonic() - s.window_start) >= self.window_size:
            self._reset_locked(s)
        s.total += 1
        if not success:
            s.errors += 1

    @staticmethod
    def _reset_locked(s):
        s.total = 0
        s.errors = 0
        s.window_start = time.monotonic()
