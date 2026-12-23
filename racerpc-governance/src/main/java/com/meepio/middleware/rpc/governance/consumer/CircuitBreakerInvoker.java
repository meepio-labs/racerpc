package com.meepio.middleware.rpc.governance.consumer;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.Invocation;
import com.meepio.middleware.rpc.cluster.InvocationAction;
import com.meepio.middleware.rpc.core.SafeMetrics;
import com.meepio.middleware.rpc.governance.CircuitBreaker;
import com.meepio.middleware.rpc.governance.CircuitState;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.observation.MetricsRegistry;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Consumer 端熔断装饰器：包裹任意 ClusterInvoker，在调用前后驱动熔断状态机。
 * <p>
 * 设计为装饰器而非新 ClusterInvoker 实现：熔断与容错策略（failfast/failover）正交，
 * 该构造方式使用接口级 serviceKey，同一接口共用窗口。
 * <p>
 * 开路时返回 CIRCUIT。为兼容原有装饰器，所有下游失败都计入采样。
 */
public class CircuitBreakerInvoker implements ClusterInvoker {

    private final ClusterInvoker delegate;
    private final CircuitBreaker circuitBreaker;
    private volatile MetricsProvider metrics = new SafeMetrics(MetricsRegistry.get());

    public CircuitBreakerInvoker(ClusterInvoker delegate, CircuitBreaker circuitBreaker) {
        this.delegate = delegate;
        this.circuitBreaker = circuitBreaker;
    }

    public void setMetricsProvider(MetricsProvider metrics) {
        this.metrics = new SafeMetrics(metrics == null ? MetricsRegistry.get() : metrics);
    }

    private synchronized void emitCircuitState(String key) {
        CircuitState s = circuitBreaker.state(key);
        // 用三个 label 值的 gauge，当前态置 1 其余置 0，便于 PromQL 直接 sum by(state)
        for (CircuitState state : CircuitState.values()) {
            metrics.setGauge("rpc_governance_circuit_state", state == s ? 1 : 0,
                    tags(key, state.name().toLowerCase(java.util.Locale.ROOT)));
        }
    }

    private static Map<String, String> tags(String service, String state) {
        Map<String, String> m = new LinkedHashMap<String, String>();
        m.put("service", service);
        m.put("state", state);
        return m;
    }

    @Override
    public CompletableFuture<Object> invoke(final List<InstanceInfo> invokers,
                                            final Invocation invocation,
                                            final InvocationAction action) {
        final String key = invocation.getServiceKey();
        CircuitBreaker.Permit permit = circuitBreaker.acquire(key);
        if (permit == null) {
            emitCircuitState(key);
            CompletableFuture<Object> f = new CompletableFuture<Object>();
            f.completeExceptionally(new RpcException(RpcErrorCode.CIRCUIT,
                    "circuit open for " + key));
            return f;
        }
        if (circuitBreaker.state(key) == CircuitState.HALF_OPEN) emitCircuitState(key);
        final long start = System.nanoTime();
        CompletableFuture<Object> result;
        try {
            result = delegate.invoke(invokers, invocation, action);
        } catch (RuntimeException | Error failure) {
            finish(key, permit, start, failure);
            throw failure;
        }
        CompletableFuture<Object> handled = new CompletableFuture<>();
        result.whenComplete((value, failure) -> {
            try {
                finish(key, permit, start, failure);
                if (failure == null) handled.complete(value);
                else handled.completeExceptionally(failure);
            } catch (Throwable policyFailure) {
                handled.completeExceptionally(policyFailure);
            }
        });
        return handled;
    }

    private void finish(String key, CircuitBreaker.Permit permit, long start, Throwable failure) {
        permit.finish(java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start), failure);
        emitCircuitState(key);
    }

    @Override
    public String type() {
        return delegate.type() + "+circuit";
    }
}
