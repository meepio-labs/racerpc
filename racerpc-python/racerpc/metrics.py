"""Prometheus 指标，命名与标签与 Java/Go/Node 四端一致。

指标：
  rpc_server_requests_total{service,method,result}
  rpc_server_duration_seconds{service,method}
  rpc_server_inflight
  rpc_server_method_inflight{service,method}
  rpc_server_service_inflight{service}
  rpc_client_requests_total{service,method,result}
  rpc_client_duration_seconds{service,method}
  rpc_governance_ratelimit_total{service,result}
  rpc_governance_circuit_state{service,state}
  rpc_governance_fallback_total{service,reason,outcome}
"""
import time

try:
    from prometheus_client import (
        Counter as _Counter,
        Gauge as _Gauge,
        Histogram as _Histogram,
        CollectorRegistry,
        generate_latest,
        CONTENT_TYPE_LATEST,
        REGISTRY as _DEFAULT_REGISTRY,
    )
    _HAS_PROM = True
except ImportError:  # pragma: no cover - 运行期未装 prometheus_client 时降级为空实现
    _HAS_PROM = False

if _HAS_PROM:
    _REG = CollectorRegistry()

    _server_requests = _Counter(
        "rpc_server_requests_total", "RPC server requests processed",
        ["service", "method", "result"], registry=_REG)
    _server_duration = _Histogram(
        "rpc_server_duration_seconds", "RPC server handle duration in seconds",
        ["service", "method"], registry=_REG)
    _server_inflight = _Gauge(
        "rpc_server_inflight", "RPC server in-flight requests", registry=_REG)
    _server_method_inflight = _Gauge(
        "rpc_server_method_inflight", "RPC server in-flight requests per method",
        ["service", "method"], registry=_REG)
    _server_service_inflight = _Gauge(
        "rpc_server_service_inflight", "RPC server in-flight requests per service",
        ["service"], registry=_REG)
    _client_requests = _Counter(
        "rpc_client_requests_total", "RPC client requests sent",
        ["service", "method", "result"], registry=_REG)
    _client_duration = _Histogram(
        "rpc_client_duration_seconds", "RPC client invoke duration in seconds",
        ["service", "method"], registry=_REG)
    _ratelimit_total = _Counter(
        "rpc_governance_ratelimit_total", "Rate limiter decisions",
        ["service", "result"], registry=_REG)
    _circuit_state = _Gauge(
        "rpc_governance_circuit_state",
        "Circuit breaker state (1 for current state, 0 otherwise)",
        ["service", "state"], registry=_REG)
    _fallback_total = _Counter(
        "rpc_governance_fallback_total", "Consumer fallback decisions",
        ["service", "reason", "outcome"], registry=_REG)

    def server_request_start():
        _server_inflight.inc()

    def server_request_end():
        _server_inflight.dec()

    def server_request_done(service, method, result, start):
        _server_requests.labels(service=service, method=method, result=result).inc()
        _server_duration.labels(service=service, method=method).observe(time.time() - start)

    def method_inflight(service, method, value):
        _server_method_inflight.labels(service=service, method=method).set(value)

    def service_inflight(service, value):
        _server_service_inflight.labels(service=service).set(value)

    def client_request_done(service, method, result, start):
        _client_requests.labels(service=service, method=method, result=result).inc()
        _client_duration.labels(service=service, method=method).observe(time.time() - start)

    def ratelimit_decision(service, result):
        _ratelimit_total.labels(service=service, result=result).inc()

    def circuit_state(service, state):
        # 当前态置 1，其余态置 0，恢复后不会残留旧状态为 1。
        for candidate in ("closed", "open", "half_open"):
            _circuit_state.labels(service=service, state=candidate).set(
                1 if candidate == state else 0)

    def fallback_decision(service, reason, outcome):
        _fallback_total.labels(
            service=service, reason=reason, outcome=outcome).inc()

    def render():
        return generate_latest(_REG)

    def content_type():
        return CONTENT_TYPE_LATEST
else:  # pragma: no cover
    def _noop(*a, **kw):
        pass

    server_request_start = _noop
    server_request_end = _noop
    server_request_done = _noop
    method_inflight = _noop
    service_inflight = _noop
    client_request_done = _noop
    ratelimit_decision = _noop
    circuit_state = _noop
    fallback_decision = _noop

    def render():
        return b""

    def content_type():
        return "text/plain; version=0.0.4"
