"""metrics 模块单测：验证四端一致的指标命名与标签都能在 /metrics 输出中出现。"""
from racerpc import metrics


def test_all_metrics_present():
    metrics.server_request_start()
    metrics.server_request_done("svc.A", "echo", "success", 0.0)
    metrics.server_request_end()
    metrics.client_request_done("svc.A", "echo", "error", 0.0)
    metrics.ratelimit_decision("svc.B", "limit")
    metrics.ratelimit_decision("svc.B", "allow")
    metrics.circuit_state("svc.B", "open")

    out = metrics.render().decode("utf-8")
    for want in [
        "rpc_server_requests_total{",
        "rpc_server_duration_seconds_bucket{",
        "rpc_server_inflight ",
        "rpc_client_requests_total{",
        "rpc_client_duration_seconds_bucket{",
        "rpc_governance_ratelimit_total{",
        "rpc_governance_circuit_state{",
        'result="success"',
        'result="error"',
        'result="limit"',
        'result="allow"',
        'state="open"',
        'service="svc.A"',
        'service="svc.B"',
    ]:
        assert want in out, f"missing {want!r} in metrics output:\n{out}"


def test_circuit_state_clears_previous_states():
    metrics.circuit_state("svc.Z", "open")
    metrics.circuit_state("svc.Z", "closed")
    out = metrics.render().decode("utf-8")
    for state, want in (("closed", 1.0), ("open", 0.0), ("half_open", 0.0)):
        line = 'rpc_governance_circuit_state{service="svc.Z",state="%s"} %s' % (
            state, "1.0" if want == 1.0 else "0.0")
        assert line in out, "missing %r in metrics output:\n%s" % (line, out)
