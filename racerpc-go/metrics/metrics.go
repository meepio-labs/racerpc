// Package metrics 提供 Go 侧 Prometheus 指标，命名与标签与 Java/Python/Node 四端一致。
//
// 指标：
//
//	rpc_server_requests_total{service,method,result}
//	rpc_server_duration_seconds{service,method}
//	rpc_server_inflight
//	rpc_server_method_inflight{service,method}
//	rpc_server_service_inflight{service}
//	rpc_client_requests_total{service,method,result}
//	rpc_client_duration_seconds{service,method}
//	rpc_governance_ratelimit_total{service,result}
//	rpc_governance_circuit_state{service,state}
//	rpc_governance_fallback_total{service,reason,outcome}
package metrics

import (
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	serverRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_server_requests_total",
		Help: "RPC server requests processed",
	}, []string{"service", "method", "result"})

	serverDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "rpc_server_duration_seconds",
		Help:    "RPC server handle duration in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{"service", "method"})

	serverInflight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "rpc_server_inflight",
		Help: "RPC server in-flight requests",
	})

	serverMethodInflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_server_method_inflight",
		Help: "RPC server in-flight requests per method",
	}, []string{"service", "method"})

	serverServiceInflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_server_service_inflight",
		Help: "RPC server in-flight requests per service",
	}, []string{"service"})

	clientRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_client_requests_total",
		Help: "RPC client requests sent",
	}, []string{"service", "method", "result"})

	clientDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "rpc_client_duration_seconds",
		Help:    "RPC client invoke duration in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{"service", "method"})

	ratelimitTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_governance_ratelimit_total",
		Help: "Rate limiter decisions",
	}, []string{"service", "result"})

	circuitState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_governance_circuit_state",
		Help: "Circuit breaker state (1 for current state, 0 otherwise)",
	}, []string{"service", "state"})

	fallbackTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_governance_fallback_total",
		Help: "Consumer fallback decisions",
	}, []string{"service", "reason", "outcome"})
)

var registerOnce sync.Once

// Init 注册所有指标到默认 registry，幂等。
func Init() {
	registerOnce.Do(func() {
		prometheus.MustRegister(serverRequests, serverDuration, serverInflight,
			serverMethodInflight, serverServiceInflight,
			clientRequests, clientDuration, ratelimitTotal, circuitState, fallbackTotal)
	})
}

// Handler 返回可挂到 http.Server 的 /metrics 处理器。首次调用自动 Init()。
func Handler() http.Handler {
	Init()
	return promhttp.Handler()
}

// --- server side ---

// ServerRequestStart 标记一个服务端请求开始，返回 inflight 释放函数 + 起始时间。
func ServerRequestStart() func() {
	serverInflight.Inc()
	return func() { serverInflight.Dec() }
}

// ServerRequestDone 上报服务端请求结果与耗时。
func ServerRequestDone(service, method, result string, start time.Time) {
	serverRequests.WithLabelValues(service, method, result).Inc()
	serverDuration.WithLabelValues(service, method).Observe(time.Since(start).Seconds())
}

// MethodInflight 上报方法级在途数量（对齐 Java rpc_server_method_inflight）。
func MethodInflight(service, method string, value int) {
	serverMethodInflight.WithLabelValues(service, method).Set(float64(value))
}

// ServiceInflight 上报服务级在途数量（对齐 Java rpc_server_service_inflight）。
func ServiceInflight(service string, value int) {
	serverServiceInflight.WithLabelValues(service).Set(float64(value))
}

// --- client side ---

// ClientRequestDone 上报客户端调用结果与耗时。
func ClientRequestDone(service, method, result string, start time.Time) {
	clientRequests.WithLabelValues(service, method, result).Inc()
	clientDuration.WithLabelValues(service, method).Observe(time.Since(start).Seconds())
}

// --- governance ---

// RatelimitDecision 上报一次限流判定（result = "allow" | "limit"）。
func RatelimitDecision(service, result string) {
	ratelimitTotal.WithLabelValues(service, result).Inc()
}

// CircuitState 上报熔断器状态（state = "closed" | "open" | "half_open"）。
// 当前态置 1，其余态置 0，恢复后不会残留旧状态为 1。
func CircuitState(service, state string) {
	for _, candidate := range []string{"closed", "open", "half_open"} {
		value := 0.0
		if candidate == state {
			value = 1
		}
		circuitState.WithLabelValues(service, candidate).Set(value)
	}
}

// FallbackDecision 上报一次降级结果（outcome = "success" | "failure"）。
func FallbackDecision(service, reason, outcome string) {
	fallbackTotal.WithLabelValues(service, reason, outcome).Inc()
}
