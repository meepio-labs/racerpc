package com.meepio.middleware.rpc.governance.sentinel;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import org.junit.Test;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class SentinelProviderAdmissionTest {
    private static SentinelProviderProperties.Rule rule(String service, String method, Integer qps) {
        SentinelProviderProperties.Rule rule = new SentinelProviderProperties.Rule();
        rule.setServiceKey(service);
        rule.setMethod(method);
        rule.setQps(qps);
        return rule;
    }

    private static void check(SentinelProviderAdmission adapter, String service, String method) {
        adapter.check(service, method, "native", Collections.emptyMap());
    }

    @Test
    public void serviceBudgetIsSharedAndMethodRejectionsDoNotSpendIt() {
        SentinelProviderAdmission adapter = new SentinelProviderAdmission(Arrays.asList(
                rule("orders", null, 1), rule("orders", "export", 0)));
        for (int i = 0; i < 20; i++) {
            RpcException rejection = assertThrows(RpcException.class, () -> check(adapter, "orders", "export"));
            assertEquals(RpcErrorCode.LIMIT, rejection.getCode());
            assertTrue(rejection.getCause() instanceof FlowException);
        }
        check(adapter, "orders", "query");
        assertThrows(RpcException.class, () -> check(adapter, "orders", "list"));
        check(adapter, "other", "list");
        assertNull(ContextUtil.getContext());
    }

    @Test
    public void positiveMethodQuotaRejectsBurstAndRecoversAsWindowExpires() throws Exception {
        SentinelProviderAdmission adapter = new SentinelProviderAdmission(Collections.singletonList(rule("burst", "export", 2)));
        check(adapter, "burst", "export");
        check(adapter, "burst", "export");
        assertThrows(RpcException.class, () -> check(adapter, "burst", "export"));
        check(adapter, "burst", "query");
        long start = System.nanoTime();
        while (true) {
            try {
                check(adapter, "burst", "export");
                return;
            } catch (RpcException blocked) {
                assertTrue("Sentinel window did not recover", System.nanoTime() - start < TimeUnit.SECONDS.toNanos(3));
                Thread.sleep(20);
            }
        }
    }

    @Test
    public void leavesApplicationSentinelRulesAndCallerContextIntact() throws Exception {
        List<FlowRule> previous = FlowRuleManager.getRules();
        try {
            FlowRule existing = new FlowRule("existing-http").setCount(0);
            FlowRuleManager.loadRules(Collections.singletonList(existing));
            SentinelProviderAdmission adapter = new SentinelProviderAdmission(Collections.singletonList(rule("local", "hot", 0)));
            try (Entry outer = SphU.entry("business")) {
                assertThrows(RpcException.class, () -> check(adapter, "local", "hot"));
                assertSame(outer, ContextUtil.getContext().getCurEntry());
                assertThrows(FlowException.class, () -> SphU.entry("existing-http"));
            }
            List<FlowRule> installed = FlowRuleManager.getRules();
            assertEquals(2, installed.size());
            assertTrue(installed.stream().anyMatch(item -> "existing-http".equals(item.getResource())));
            assertTrue(installed.stream().anyMatch(item -> "racerpc:provider:method:local#hot".equals(item.getResource())));
        } finally {
            FlowRuleManager.loadRules(previous);
        }
    }

    @Test
    public void publishesAllowAndLimitDecisions() {
        RecordingMetrics metrics = new RecordingMetrics();
        SentinelProviderAdmission adapter = new SentinelProviderAdmission(
                Collections.singletonList(rule("metered", "hot", 0)), metrics);

        check(adapter, "metered", "cold");
        assertThrows(RpcException.class, () -> check(adapter, "metered", "hot"));

        assertEquals(1.0, metrics.counter("rpc_governance_ratelimit_total", "metered", "allow"), 0);
        assertEquals(1.0, metrics.counter("rpc_governance_ratelimit_total", "metered", "limit"), 0);
        assertEquals(0.0, metrics.counter("rpc_governance_ratelimit_total", "unmetered", "allow"), 0);
    }

    private static final class RecordingMetrics implements MetricsProvider {
        private final Map<String, Double> counters = new HashMap<>();

        @Override
        public void incrementCounter(String name, Map<String, String> tags) {
            counters.merge(name + "|" + tags.get("service") + "|" + tags.get("result"), 1.0, Double::sum);
        }

        @Override
        public void recordHistogram(String name, long value, Map<String, String> tags) {
        }

        @Override
        public void setGauge(String name, double value, Map<String, String> tags) {
        }

        @Override
        public String type() {
            return "test";
        }

        double counter(String name, String service, String result) {
            return counters.getOrDefault(name + "|" + service + "|" + result, 0.0);
        }
    }

    @Test
    public void invalidAndDuplicateRulesFailAtStartup() {
        SentinelProviderProperties.Rule valid = rule("orders", null, 20);
        assertThrows(IllegalArgumentException.class, () -> new SentinelProviderAdmission(Arrays.asList(valid, valid)));
        for (SentinelProviderProperties.Rule bad : Arrays.asList(rule("", null, 20), rule("orders", "", 2),
                rule("orders", "save", -1), rule("orders", null, null))) {
            assertThrows(IllegalArgumentException.class, () -> new SentinelProviderAdmission(Collections.singletonList(bad)));
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    public static class TestApplication { }

    @Test
    public void bootDiscoversAdapterOnlyWhenEnabled() {
        for (boolean enabled : new boolean[]{false, true}) {
            try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
                Map<String, Object> props = new HashMap<>();
                props.put("rpc.governance.sentinel.enabled", enabled);
                props.put("rpc.governance.sentinel.rules[0].service-key", "boot");
                props.put("rpc.governance.sentinel.rules[0].qps", 0);
                ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", props));
                ctx.register(TestApplication.class);
                ctx.refresh();
                assertEquals(enabled ? 1 : 0, ctx.getBeansOfType(SentinelProviderAdmission.class).size());
                if (enabled) assertThrows(RpcException.class, () -> check(ctx.getBean(SentinelProviderAdmission.class), "boot", "read"));
            }
        }
    }
}
