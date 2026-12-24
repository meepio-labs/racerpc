package com.meepio.middleware.rpc.governance.consumer;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.core.SafeMetrics;
import com.meepio.middleware.rpc.core.UnaryCallPolicy;
import com.meepio.middleware.rpc.governance.CircuitBreaker;
import com.meepio.middleware.rpc.governance.CircuitState;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.observation.MetricsRegistry;

import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/** Per-consumer configuration, shared across references to the same service in this factory. */
public final class ConsumerGovernance implements UnaryCallPolicy {
    private static final String SERVICE_DEFAULT = "*";
    private static final Object[] NO_ARGS = {};
    private final Map<String, Map<String, Rule>> services = new HashMap<>();
    private final MetricsProvider metrics;

    public ConsumerGovernance(List<ConsumerRule> settings, Function<String, RpcFallback> fallbacks,
                              MetricsProvider metrics) {
        this.metrics = new SafeMetrics(metrics == null ? MetricsRegistry.get() : metrics);
        for (ConsumerRule setting : settings) {
            String service = required(setting.getServiceKey(), "service-key");
            String method = setting.getMethod() == null ? SERVICE_DEFAULT : required(setting.getMethod(), "method");
            if (setting.getMethod() != null && SERVICE_DEFAULT.equals(method)) throw new IllegalArgumentException("omit method for a service rule");
            Map<String, Rule> rules = services.computeIfAbsent(service, ignored -> new HashMap<>());
            if (rules.containsKey(method)) throw new IllegalArgumentException("duplicate consumer rule: " + service + "#" + method);
            rules.put(method, new Rule(service, method, setting, fallbacks));
        }
    }

    @Override
    public Bound bind(String service, Class<?> api) {
        Map<String, Rule> rules = services.get(service);
        if (rules == null) return null;
        Set<String> missing = new HashSet<>(rules.keySet());
        missing.remove(SERVICE_DEFAULT);
        Map<Method, Rule> methods = new HashMap<>();
        for (Method method : api.getMethods()) {
            if (Modifier.isStatic(method.getModifiers())) continue;
            missing.remove(method.getName());
            Rule rule = rules.getOrDefault(method.getName(), rules.get(SERVICE_DEFAULT));
            if (rule != null) methods.put(method, rule);
        }
        if (!missing.isEmpty()) throw new IllegalArgumentException("unknown methods for " + service + ": " + missing);
        return (method, args, next) -> {
            Rule rule = methods.get(method);
            return rule == null ? next.invoke() : rule.invoke(method, args, next);
        };
    }

    private static String required(String value, String name) {
        if (value == null || value.trim().isEmpty()) throw new IllegalArgumentException("missing consumer rule " + name);
        return value.trim();
    }

    private static Set<RpcErrorCode> codes(Set<RpcErrorCode> values, String name) {
        if (values == null || values.isEmpty()) throw new IllegalArgumentException("empty " + name);
        return EnumSet.copyOf(values);
    }

    private static RpcException rpcFailure(Throwable error) {
        while ((error instanceof CompletionException || error instanceof ExecutionException) && error.getCause() != null) {
            error = error.getCause();
        }
        if (error instanceof TimeoutException) return new RpcException(RpcErrorCode.TIMEOUT, "consumer wait timed out", error);
        return error instanceof RpcException ? (RpcException) error : null;
    }

    private final class Rule {
        final String service, scope;
        final CircuitBreaker breaker;
        final Set<RpcErrorCode> recorded, fallbackOn;
        final RpcFallback fallback;
        volatile CircuitState published;

        Rule(String service, String scope, ConsumerRule setting, Function<String, RpcFallback> fallbacks) {
            this.service = service;
            this.scope = scope;
            ConsumerRule.Circuit circuit = setting.getCircuit();
            breaker = circuit == null ? null : circuit.create();
            recorded = circuit == null ? Collections.emptySet() : codes(circuit.getRecordOn(), "record-on");
            String bean = setting.getFallbackBean();
            fallback = bean == null ? null : java.util.Objects.requireNonNull(fallbacks.apply(required(bean, "fallback-bean")), bean);
            if (fallback == null && (breaker == null || setting.getFallbackOn() != null)) {
                throw new IllegalArgumentException("consumer rule requires a circuit or fallback-bean: " + service + "#" + scope);
            }
            fallbackOn = setting.getFallbackOn() == null
                    ? EnumSet.of(RpcErrorCode.CIRCUIT, RpcErrorCode.TIMEOUT, RpcErrorCode.NETWORK)
                    : codes(setting.getFallbackOn(), "fallback-on");
            if (breaker != null) publishState();
        }

        Object invoke(Method method, Object[] args, Call next) throws Throwable {
            CircuitBreaker.Permit permit = null;
            if (breaker != null) {
                permit = breaker.acquire(service);
                publishState();
                if (permit == null) {
                    metrics.incrementCounter("rpc_consumer_circuit_rejections_total", tags(method.getName()));
                    RpcException open = new RpcException(RpcErrorCode.CIRCUIT, "circuit open for " + service + "#" + scope);
                    return recover(method, args, open, open);
                }
            }
            long start = System.nanoTime();
            Object value;
            try {
                value = next.invoke();
            } catch (Throwable error) {
                RpcException cause = rpcFailure(error);
                if (permit != null) {
                    if (cause != null && recorded.contains(cause.getCode())) permit.finish(elapsed(start), cause);
                    else permit.ignore();
                    publishState();
                }
                return recover(method, args, cause, error);
            }
            if (permit != null) {
                permit.finish(elapsed(start), null);
                publishState();
            }
            return value;
        }

        Object recover(Method method, Object[] args, RpcException cause, Throwable original) throws Throwable {
            if (fallback == null || cause == null || !fallbackOn.contains(cause.getCode())) throw original;
            Map<String, String> tags = tags(method.getName());
            tags.put("reason", cause.getCode().name());
            try {
                Object value = fallback.recover(method, args == null ? NO_ARGS : args, cause);
                Class<?> type = method.getReturnType();
                Class<?> boxed = MethodType.methodType(type).wrap().returnType();
                if (value == null ? type.isPrimitive() && type != void.class : !boxed.isInstance(value)) {
                    throw new IllegalStateException("incompatible fallback result for " + method);
                }
                tags.put("outcome", "success");
                return value;
            } catch (Throwable failure) {
                tags.put("outcome", "failure");
                throw failure;
            } finally {
                metrics.incrementCounter("rpc_consumer_fallback_total", tags);
                // 跨语言统一指标：方法级规则把方法编码进 service，与 Go/Node/Python 的治理键一致。
                Map<String, String> canonical = new HashMap<>();
                canonical.put("service", governanceKey());
                canonical.put("reason", cause.getCode().name());
                canonical.put("outcome", tags.get("outcome"));
                metrics.incrementCounter("rpc_governance_fallback_total", canonical);
            }
        }

        void publishState() {
            if (published != breaker.state(service)) updateStateGauge();
        }

        private synchronized void updateStateGauge() {
            CircuitState current = breaker.state(service);
            if (current == published) return;
            for (CircuitState state : CircuitState.values()) {
                String name = state.name().toLowerCase(Locale.ROOT);
                // 方法级明细保留 method 维度，便于定位具体规则。
                Map<String, String> tags = new HashMap<>();
                tags.put("service", service);
                tags.put("method", scope);
                tags.put("state", name);
                metrics.setGauge("rpc_consumer_circuit_state", current == state ? 1 : 0, tags);
                // 跨语言统一指标：方法级规则把方法编码进 service，与 Go/Node/Python 的治理键一致。
                Map<String, String> canonical = new HashMap<>();
                canonical.put("service", governanceKey());
                canonical.put("state", name);
                metrics.setGauge("rpc_governance_circuit_state", current == state ? 1 : 0, canonical);
            }
            published = current;
        }

        private String governanceKey() {
            return SERVICE_DEFAULT.equals(scope) ? service : service + "#" + scope;
        }

        Map<String, String> tags(String method) {
            Map<String, String> tags = new HashMap<>();
            tags.put("service", service);
            tags.put("method", method);
            return tags;
        }
    }

    private static long elapsed(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }
}
