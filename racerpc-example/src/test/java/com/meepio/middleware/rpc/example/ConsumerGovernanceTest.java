package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.core.RpcIdempotent;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.core.UnaryCallPolicy;
import com.meepio.middleware.rpc.governance.consumer.ConsumerGovernance;
import com.meepio.middleware.rpc.governance.consumer.ConsumerRule;
import com.meepio.middleware.rpc.governance.consumer.RpcFallback;
import com.meepio.middleware.rpc.observation.MetricsRegistry;
import com.meepio.middleware.rpc.observation.PrometheusMetricsProvider;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import com.meepio.middleware.rpc.spring.RpcReferenced;
import com.meepio.middleware.rpc.spring.RpcService;
import io.prometheus.client.CollectorRegistry;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.springframework.beans.BeansException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import static org.junit.Assert.*;

public class ConsumerGovernanceTest {
    public interface Reports {
        @RpcIdempotent String export(String id);
        int query();
    }

    private static final String KEY = ServiceKeyUtil.build("default", Reports.class.getName(), "1.0.0");

    @RpcService(interfaceClass = Reports.class)
    public static class Provider implements Reports {
        final AtomicInteger exports = new AtomicInteger();
        volatile boolean healthy;
        final CountDownLatch probeStarted = new CountDownLatch(1);
        final CountDownLatch finishProbe = new CountDownLatch(1);

        public String export(String id) {
            int attempt = exports.incrementAndGet();
            if ("probe".equals(id)) {
                probeStarted.countDown();
                try {
                    if (!finishProbe.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("probe timed out");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            if (healthy || attempt == 2) return id;
            throw new RpcException(RpcErrorCode.TIMEOUT, "upstream timed out");
        }
        public int query() { return 42; }
    }

    public static class Client {
        @RpcReferenced(interfaceClass = Reports.class, cluster = "failover", retries = 1, timeoutMillis = 4000)
        Reports reports;
    }

    private Map<String, Object> properties() {
        String rule = "rpc.governance.consumer-rules[0].";
        Map<String, Object> p = new HashMap<>();
        p.put("rpc.provider.listeners.native", 0);
        p.put(rule + "service-key", KEY);
        p.put(rule + "method", "export");
        p.put(rule + "circuit.min-requests", 2);
        p.put(rule + "circuit.error-rate-threshold", 0.65);
        p.put(rule + "circuit.cooldown-millis", 60000);
        p.put(rule + "fallback-bean", "cachedReport");
        p.put(rule + "fallback-on[0]", "TIMEOUT");
        p.put(rule + "fallback-on[1]", "CIRCUIT");
        return p;
    }

    @Test
    public void springProxyCountsFinalRetryResultAndSkipsWireOnOpen() {
        Thread caller = Thread.currentThread();
        CollectorRegistry samples = new CollectorRegistry();
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties()));
            ctx.registerBean("cachedReport", RpcFallback.class, () -> (method, args, cause) -> {
                assertSame(caller, Thread.currentThread());
                return "cached-" + args[0] + "-" + cause.getCode();
            });
            ctx.registerBean(PrometheusMetricsProvider.class, () -> new PrometheusMetricsProvider(samples));
            ctx.register(RpcAutoConfiguration.class, Client.class, Provider.class);
            ctx.refresh();
            Reports reports = ctx.getBean(Client.class).reports;
            assertEquals("a", reports.export("a"));
            assertEquals("cached-b-TIMEOUT", reports.export("b"));
            assertEquals("cached-c-TIMEOUT", reports.export("c"));
            assertEquals("cached-d-CIRCUIT", reports.export("d"));
            assertEquals(6, ctx.getBean(Provider.class).exports.get());
            assertEquals(42, reports.query());
            String[] route = {"service", "method"};
            String[] outcome = {"service", "method", "outcome"};
            assertEquals(1, samples.getSampleValue("rpc_consumer_circuit_rejections_total", route,
                    new String[]{KEY, "export"}), 0);
            assertEquals(4, samples.getSampleValue("rpc_client_logical_calls_total", outcome,
                    new String[]{KEY, "export", "success"}), 0);
            assertEquals(5, samples.getSampleValue("rpc_client_attempts_total", outcome,
                    new String[]{KEY, "export", "TIMEOUT"}), 0);
            assertEquals(2, samples.getSampleValue("rpc_consumer_fallback_total",
                    new String[]{"service","method","reason","outcome"}, new String[]{KEY,"export","TIMEOUT","success"}), 0);
            assertEquals(2, samples.getSampleValue("rpc_governance_fallback_total",
                    new String[]{"service","reason","outcome"}, new String[]{KEY + "#export","TIMEOUT","success"}), 0);
            assertEquals(1, samples.getSampleValue("rpc_consumer_circuit_state",
                    new String[]{"service","method","state"}, new String[]{KEY,"export","open"}), 0);
            assertEquals(1, samples.getSampleValue("rpc_governance_circuit_state",
                    new String[]{"service","state"}, new String[]{KEY + "#export","open"}), 0);
            assertEquals(0, samples.getSampleValue("rpc_governance_circuit_state",
                    new String[]{"service","state"}, new String[]{KEY + "#export","closed"}), 0);
        }
    }

    @Test
    public void halfOpenAllowsOneWireProbeWhileQueriesContinue() throws Exception {
        Map<String, Object> p = properties();
        String prefix = "rpc.governance.consumer-rules[0].";
        p.put(prefix + "circuit.cooldown-millis", 10);
        p.put(prefix + "circuit.min-requests", 1);
        p.remove(prefix + "fallback-bean");
        p.remove(prefix + "fallback-on[0]");
        p.remove(prefix + "fallback-on[1]");
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", p));
            ctx.register(RpcAutoConfiguration.class, Client.class, Provider.class);
            ctx.refresh();
            Reports reports = ctx.getBean(Client.class).reports;
            Provider provider = ctx.getBean(Provider.class);
            // First logical call succeeds on retry. The next two fail and cross the 0.65 threshold.
            assertEquals("first", reports.export("first"));
            for (int i = 0; i < 2; i++) {
                assertEquals(RpcErrorCode.TIMEOUT, assertThrows(RpcException.class, () -> reports.export("fail")).getCode());
            }
            provider.healthy = true;
            TimeUnit.MILLISECONDS.sleep(20);
            CompletableFuture<String> probe = CompletableFuture.supplyAsync(() -> reports.export("probe"));
            try {
                assertTrue(provider.probeStarted.await(4, TimeUnit.SECONDS));
                assertEquals(RpcErrorCode.CIRCUIT, assertThrows(RpcException.class, () -> reports.export("blocked")).getCode());
                assertEquals(42, reports.query());
                assertEquals(7, provider.exports.get());
            } finally {
                provider.finishProbe.countDown();
            }
            assertEquals("probe", probe.get(4, TimeUnit.SECONDS));
            assertEquals("recovered", reports.export("recovered"));
        }
    }

    private ConsumerRule serviceRule() {
        ConsumerRule rule = new ConsumerRule();
        rule.setServiceKey(KEY);
        ConsumerRule.Circuit circuit = new ConsumerRule.Circuit();
        circuit.setMinRequests(1);
        rule.setCircuit(circuit);
        return rule;
    }

    @Test
    public void serviceWindowIsSharedAndMethodOverrideIsIndependent() throws Throwable {
        ConsumerRule defaults = serviceRule();
        ConsumerRule queryRule = new ConsumerRule();
        queryRule.setServiceKey(KEY);
        queryRule.setMethod("query");
        queryRule.setFallbackBean("local");
        queryRule.setFallbackOn(Collections.singleton(RpcErrorCode.LIMIT));
        RpcException timeout = new RpcException(RpcErrorCode.TIMEOUT, "timeout");
        RpcException limit = new RpcException(RpcErrorCode.LIMIT, "limit");
        UnaryCallPolicy.Call timedOut = () -> { throw timeout; };
        UnaryCallPolicy.Call limited = () -> { throw limit; };
        Method export = Reports.class.getMethod("export", String.class);
        Method query = Reports.class.getMethod("query");
        for (boolean override : new boolean[]{false, true}) {
            ConsumerGovernance policy = new ConsumerGovernance(override ? Arrays.asList(defaults, queryRule)
                    : Collections.singletonList(defaults), name -> (m, a, cause) -> 99, MetricsRegistry.get());
            UnaryCallPolicy.Bound bound = policy.bind(KEY, Reports.class);
            assertNull(policy.bind("other", Reports.class));
            assertSame(limit, assertThrows(RpcException.class, () -> bound.invoke(export, null, limited)));
            assertSame(timeout, assertThrows(RpcException.class, () -> bound.invoke(export, null, timedOut)));
            if (override) {
                assertEquals(99, bound.invoke(query, null, limited));
                assertSame(timeout, assertThrows(RpcException.class, () -> bound.invoke(query, null, timedOut)));
            } else {
                UnaryCallPolicy.Bound another = policy.bind(KEY, Reports.class);
                assertEquals(RpcErrorCode.CIRCUIT, assertThrows(RpcException.class,
                        () -> another.invoke(query, null, () -> 42)).getCode());
            }
        }
    }

    @Test
    public void fallbackContractAndNonRpcFailuresAreVisible() throws Throwable {
        ConsumerRule rule = new ConsumerRule();
        rule.setServiceKey(KEY);
        rule.setFallbackBean("local");
        Method query = Reports.class.getMethod("query");
        IllegalStateException localError = new IllegalStateException("cache unavailable");
        AtomicInteger calls = new AtomicInteger();
        ConsumerGovernance policy = new ConsumerGovernance(Collections.singletonList(rule), name -> (m, a, cause) -> {
            assertEquals(0, a.length);
            switch (calls.incrementAndGet()) {
                case 1: return null;
                case 2: return "wrong type";
                default: throw localError;
            }
        }, MetricsRegistry.get());
        UnaryCallPolicy.Bound bound = policy.bind(KEY, Reports.class);
        UnaryCallPolicy.Call network = () -> { throw new RpcException(RpcErrorCode.NETWORK, "failed"); };
        assertThrows(CancellationException.class, () -> bound.invoke(query, null, () -> { throw new CancellationException(); }));
        assertSame(localError, assertThrows(IllegalStateException.class,
                () -> bound.invoke(query, null, () -> { throw localError; })));
        assertThrows(IllegalStateException.class, () -> bound.invoke(query, null, network));
        assertThrows(IllegalStateException.class, () -> bound.invoke(query, null, network));
        assertSame(localError, assertThrows(IllegalStateException.class, () -> bound.invoke(query, null, network)));
        assertEquals(3, calls.get());
    }

    @Test
    public void rejectsInvalidRulesAndMissingFallbackDuringStartup() {
        ConsumerRule rule = serviceRule();
        assertThrows(IllegalArgumentException.class, () -> new ConsumerGovernance(
                Arrays.asList(rule, rule), null, MetricsRegistry.get()));
        rule.setMethod("typo");
        ConsumerGovernance policy = new ConsumerGovernance(Collections.singletonList(rule), null, MetricsRegistry.get());
        assertThrows(IllegalArgumentException.class, () -> policy.bind(KEY, Reports.class));
        rule.getCircuit().setErrorRateThreshold(Double.NaN);
        assertThrows(IllegalArgumentException.class, () -> new ConsumerGovernance(
                Collections.singletonList(rule), null, MetricsRegistry.get()));
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties()));
            ctx.register(RpcAutoConfiguration.class);
            BeansException failure = assertThrows(BeansException.class, ctx::refresh);
            assertTrue(failure.getMostSpecificCause().getMessage().contains("cachedReport"));
        }
    }
}
