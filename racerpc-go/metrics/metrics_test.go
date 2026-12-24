package metrics

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func nowMinusMs(ms int64) time.Time {
	return time.Now().Add(-time.Duration(ms) * time.Millisecond)
}

func TestCircuitStateClearsPreviousStates(t *testing.T) {
	CircuitState("svc.Z", "open")
	CircuitState("svc.Z", "closed")

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, req)
	body := rec.Body.String()

	for state, want := range map[string]string{"closed": "1", "open": "0", "half_open": "0"} {
		line := fmt.Sprintf(`rpc_governance_circuit_state{service="svc.Z",state="%s"} %s`, state, want)
		if !strings.Contains(body, line) {
			t.Fatalf("missing %q\nbody:\n%s", line, body)
		}
	}
}

func TestHandlerExposesAllMetrics(t *testing.T) {
	Init()
	// 触发各指标
	ServerRequestStart()()
	ServerRequestDone("svc.A", "echo", "success", nowMinusMs(5))
	ClientRequestDone("svc.A", "echo", "error", nowMinusMs(3))
	RatelimitDecision("svc.B", "limit")
	RatelimitDecision("svc.B", "allow")
	CircuitState("svc.B", "open")

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, req)
	body := rec.Body.String()

	for _, want := range []string{
		"rpc_server_requests_total{",
		"rpc_server_duration_seconds_bucket{",
		"rpc_server_inflight ",
		"rpc_client_requests_total{",
		"rpc_client_duration_seconds_bucket{",
		"rpc_governance_ratelimit_total{",
		"rpc_governance_circuit_state{",
		`result="success"`,
		`result="error"`,
		`result="limit"`,
		`result="allow"`,
		`state="open"`,
		`service="svc.A"`,
		`service="svc.B"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}
