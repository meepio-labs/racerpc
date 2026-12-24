package com.meepio.middleware.rpc.observation;

import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;
import io.prometheus.client.exporter.HTTPServer;

import java.util.Map;

/**
 * Prometheus 实现 MetricsProvider。
 * <p>
 * 指标命名与标签在 Java/Go/Python/Node 四端保持一致，便于跨语言统一面板：
 * <ul>
 *   <li>{@code rpc_server_requests_total{service,method,result}} —— 服务端处理计数</li>
 *   <li>{@code rpc_server_duration_seconds{service,method}} —— 服务端处理耗时直方图（秒）</li>
 *   <li>{@code rpc_server_inflight} —— 服务端在途请求数 gauge</li>
 *   <li>{@code rpc_client_requests_total{service,method,result}} —— 客户端调用计数</li>
 *   <li>{@code rpc_client_duration_seconds{service,method}} —— 客户端调用耗时直方图</li>
 *   <li>{@code rpc_governance_ratelimit_total{service,result}} —— 限流判定计数（result=allow|limit）</li>
 *   <li>{@code rpc_governance_circuit_state{service,state}} —— 熔断状态 gauge（state=closed|open|half_open，取值 0/1）</li>
 * </ul>
 * <p>
 * {@code incrementCounter("rpc_server_requests_total", {service=..., method=..., result=...})}
 * 等调用直接映射到对应 Prometheus 指标；未知指标名按 counter 兜底动态注册。
 * <p>
 * {@link #startHttpServer(int)} 启动内置 HTTPServer 暴露 /metrics。
 */
public class PrometheusMetricsProvider implements MetricsProvider {

    private final CollectorRegistry registry;
    private final Counter clientCalls;
    private final Counter clientAttempts;
    private final Counter admissionRejections;
    private final Counter serverOutcomes;
    private final Histogram logicalDuration;
    private final Histogram rejectionDuration;
    private final Gauge serviceInflight;
    private final Gauge queueDepth;
    private final Gauge connections;
    private final Counter serverRequests;
    private final Histogram serverDuration;
    private final Gauge serverInflight;
    private final Gauge methodInflight;
    private final Histogram queueWait;
    private final Counter overloadRejections;
    private final Counter clientRequests;
    private final Histogram clientDuration;
    private final Counter ratelimitTotal;
    private final Gauge circuitState;
    private final Gauge consumerCircuitState;
    private final Counter consumerCircuitRejections;
    private final Counter consumerFallback;
    private final Counter governanceFallback;

    public PrometheusMetricsProvider() {
        this(CollectorRegistry.defaultRegistry);
    }

    public PrometheusMetricsProvider(CollectorRegistry registry) {
        this.registry = registry;
        clientCalls = Counter.build().name("rpc_client_logical_calls_total")
                .help("Completed unary logical calls").labelNames("service", "method", "outcome").register(registry);
        clientAttempts = Counter.build().name("rpc_client_attempts_total")
                .help("Completed unary attempts including local rejections").labelNames("service", "method", "outcome").register(registry);
        admissionRejections = Counter.build().name("rpc_server_admission_rejections_total")
                .help("Pre-execution refusals").labelNames("service", "method", "reason").register(registry);
        serverOutcomes = Counter.build().name("rpc_server_outcomes_total")
                .help("Terminal unary response outcomes").labelNames("service", "method", "outcome").register(registry);
        logicalDuration = Histogram.build().name("rpc_client_logical_duration_seconds")
                .help("Unary call duration including retries in seconds").labelNames("service", "method").register(registry);
        rejectionDuration = Histogram.build().name("rpc_server_rejection_seconds")
                .help("Time to prepare a unary rejection in seconds").labelNames("service", "method").register(registry);
        serviceInflight = Gauge.build().name("rpc_server_service_inflight")
                .help("Admitted requests per exported service").labelNames("service").register(registry);
        queueDepth = Gauge.build().name("rpc_server_queue_depth")
                .help("Queued requests awaiting a business worker").register(registry);
        connections = Gauge.build().name("rpc_server_connections")
                .help("Open transports per listener protocol").labelNames("protocol").register(registry);
        this.serverRequests = Counter.build()
                .name("rpc_server_requests_total").help("RPC server requests processed")
                .labelNames("service", "method", "result")
                .register(registry);
        this.serverDuration = Histogram.build()
                .name("rpc_server_duration_seconds").help("RPC server handle duration in seconds")
                .labelNames("service", "method")
                .register(registry);
        this.serverInflight = Gauge.build()
                .name("rpc_server_inflight").help("RPC server in-flight requests")
                .register(registry);
        methodInflight = Gauge.build().name("rpc_server_method_inflight")
                .help("Admitted unary requests, queued or executing").labelNames("service", "method").register(registry);
        queueWait = Histogram.build().name("rpc_server_queue_wait_seconds")
                .help("Time from unary submission to worker start in seconds").labelNames("service", "method").register(registry);
        overloadRejections = Counter.build().name("rpc_server_overload_rejections_total")
                .help("Unary requests rejected for lack of server capacity").labelNames("service", "method").register(registry);
        this.clientRequests = Counter.build()
                .name("rpc_client_requests_total").help("RPC client requests sent")
                .labelNames("service", "method", "result")
                .register(registry);
        this.clientDuration = Histogram.build()
                .name("rpc_client_duration_seconds").help("RPC client invoke duration in seconds")
                .labelNames("service", "method")
                .register(registry);
        this.ratelimitTotal = Counter.build()
                .name("rpc_governance_ratelimit_total").help("Rate limiter decisions")
                .labelNames("service", "result")
                .register(registry);
        consumerCircuitState = Gauge.build().name("rpc_consumer_circuit_state")
                .help("Current consumer rule state").labelNames("service", "method", "state").register(registry);
        consumerCircuitRejections = Counter.build().name("rpc_consumer_circuit_rejections_total")
                .help("Calls short-circuited locally").labelNames("service", "method").register(registry);
        consumerFallback = Counter.build().name("rpc_consumer_fallback_total")
                .help("Completed local fallback executions").labelNames("service", "method", "reason", "outcome").register(registry);
        governanceFallback = Counter.build().name("rpc_governance_fallback_total")
                .help("Consumer fallback decisions").labelNames("service", "reason", "outcome").register(registry);
        this.circuitState = Gauge.build()
                .name("rpc_governance_circuit_state").help("Circuit breaker state (1 for current state, 0 otherwise)")
                .labelNames("service", "state")
                .register(registry);
    }

    public CollectorRegistry registry() {
        return registry;
    }

    /** 启动内置 Prometheus HTTPServer，暴露 /metrics。返回 HTTPServer 供调用方 stop。 */
    public HTTPServer startHttpServer(int port) {
        try {
            return new HTTPServer(new java.net.InetSocketAddress(port), registry);
        } catch (Exception e) {
            throw new RuntimeException("failed to start prometheus http server on port " + port, e);
        }
    }

    @Override
    public void incrementCounter(String name, Map<String, String> tags) {
        if ("rpc_client_logical_calls_total".equals(name)) {
            clientCalls.labels(lv(tags, "service", "method", "outcome")).inc();
        } else if ("rpc_consumer_circuit_rejections_total".equals(name)) {
            consumerCircuitRejections.labels(lv(tags, "service", "method")).inc();
        } else if ("rpc_consumer_fallback_total".equals(name)) {
            consumerFallback.labels(lv(tags, "service", "method", "reason", "outcome")).inc();
        } else if ("rpc_governance_fallback_total".equals(name)) {
            governanceFallback.labels(lv(tags, "service", "reason", "outcome")).inc();
        } else if ("rpc_client_attempts_total".equals(name)) {
            clientAttempts.labels(lv(tags, "service", "method", "outcome")).inc();
        } else if ("rpc_server_admission_rejections_total".equals(name)) {
            admissionRejections.labels(lv(tags, "service", "method", "reason")).inc();
        } else if ("rpc_server_outcomes_total".equals(name)) {
            serverOutcomes.labels(lv(tags, "service", "method", "outcome")).inc();
        } else if ("rpc_server_requests_total".equals(name)) {
            serverRequests.labels(lv(tags, "service", "method", "result")).inc();
        } else if ("rpc_server_overload_rejections_total".equals(name)) {
            overloadRejections.labels(lv(tags, "service", "method")).inc();
        } else if ("rpc_client_requests_total".equals(name)) {
            clientRequests.labels(lv(tags, "service", "method", "result")).inc();
        } else if ("rpc_governance_ratelimit_total".equals(name)) {
            ratelimitTotal.labels(lv(tags, "service", "result")).inc();
        } else {
            // 兜底：动态注册一个通用 counter（避免未知指标被静默丢弃）
            Counter.build().name(name).help("dynamic counter " + name)
                    .labelNames(keys(tags))
                    .register(registry).labels(vals(tags)).inc();
        }
    }

    @Override
    public void recordHistogram(String name, long value, Map<String, String> tags) {
        double seconds = value / 1_000_000_000.0; // 入参按纳秒
        if ("rpc_client_logical_duration_seconds".equals(name)) {
            logicalDuration.labels(lv(tags, "service", "method")).observe(seconds);
        } else if ("rpc_server_rejection_seconds".equals(name)) {
            rejectionDuration.labels(lv(tags, "service", "method")).observe(seconds);
        } else if ("rpc_server_duration_seconds".equals(name)) {
            serverDuration.labels(lv(tags, "service", "method")).observe(seconds);
        } else if ("rpc_server_queue_wait_seconds".equals(name)) {
            queueWait.labels(lv(tags, "service", "method")).observe(seconds);
        } else if ("rpc_client_duration_seconds".equals(name)) {
            clientDuration.labels(lv(tags, "service", "method")).observe(seconds);
        } else {
            Histogram.build().name(name).help("dynamic histogram " + name)
                    .labelNames(keys(tags))
                    .register(registry).labels(vals(tags)).observe(seconds);
        }
    }

    @Override
    public void setGauge(String name, double value, Map<String, String> tags) {
        if ("rpc_server_service_inflight".equals(name)) {
            serviceInflight.labels(lv(tags, "service")).set(value);
        } else if ("rpc_server_queue_depth".equals(name)) {
            queueDepth.set(value);
        } else if ("rpc_server_connections".equals(name)) {
            connections.labels(lv(tags, "protocol")).set(value);
        } else if ("rpc_server_inflight".equals(name)) {
            serverInflight.set(value);
        } else if ("rpc_server_method_inflight".equals(name)) {
            methodInflight.labels(lv(tags, "service", "method")).set(value);
        } else if ("rpc_consumer_circuit_state".equals(name)) {
            consumerCircuitState.labels(lv(tags, "service", "method", "state")).set(value);
        } else if ("rpc_governance_circuit_state".equals(name)) {
            circuitState.labels(lv(tags, "service", "state")).set(value);
        } else {
            Gauge.build().name(name).help("dynamic gauge " + name)
                    .labelNames(keys(tags))
                    .register(registry).labels(vals(tags)).set(value);
        }
    }

    @Override
    public String type() {
        return "prometheus";
    }

    /** 按声明的标签名顺序从 tags 中取值，缺失填空串。 */
    private static String[] lv(Map<String, String> tags, String... names) {
        String[] out = new String[names.length];
        for (int i = 0; i < names.length; i++) {
            String v = tags == null ? null : tags.get(names[i]);
            out[i] = v == null ? "" : v;
        }
        return out;
    }

    private static String[] keys(Map<String, String> tags) {
        if (tags == null || tags.isEmpty()) {
            return new String[0];
        }
        return tags.keySet().toArray(new String[0]);
    }

    private static String[] vals(Map<String, String> tags) {
        if (tags == null || tags.isEmpty()) {
            return new String[0];
        }
        return tags.values().toArray(new String[0]);
    }
}
