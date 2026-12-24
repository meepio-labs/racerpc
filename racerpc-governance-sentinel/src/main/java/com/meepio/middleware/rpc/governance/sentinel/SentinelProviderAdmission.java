package com.meepio.middleware.rpc.governance.sentinel;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.ResourceTypeConstants;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleUtil;
import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.core.SafeMetrics;
import com.meepio.middleware.rpc.core.UnaryAdmission;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.observation.MetricsRegistry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Shared Sentinel resources for all unary listeners on this Java provider.
 * <p>
 * Sentinel enforces rules through the process-wide {@link FlowRuleManager}. The adapter merges
 * its rules into the rules already registered by the application, keeping unrelated resources
 * untouched. A later application reload must include these RPC rules, or the adapter must be
 * created again.
 */
public final class SentinelProviderAdmission implements UnaryAdmission {
    private final Map<String, ServiceQuotas> services = new HashMap<>();
    private final MetricsProvider metrics;

    public SentinelProviderAdmission(List<SentinelProviderProperties.Rule> rules) {
        this(rules, MetricsRegistry.get());
    }

    public SentinelProviderAdmission(List<SentinelProviderProperties.Rule> rules, MetricsProvider metrics) {
        this.metrics = new SafeMetrics(metrics == null ? MetricsRegistry.get() : metrics);
        if (rules == null || rules.isEmpty()) throw new IllegalArgumentException("sentinel.enabled requires rules");
        List<FlowRule> flowRules = new ArrayList<>();
        for (SentinelProviderProperties.Rule config : rules) {
            if (config == null || config.getServiceKey() == null || config.getServiceKey().trim().isEmpty()) {
                throw new IllegalArgumentException("sentinel rule requires service-key");
            }
            String service = config.getServiceKey().trim();
            String method = config.getMethod() == null ? null : config.getMethod().trim();
            if (method != null && method.isEmpty()) throw new IllegalArgumentException("empty sentinel rule method");
            if (config.getQps() == null || config.getQps() < 0) {
                throw new IllegalArgumentException("sentinel rule requires nonnegative qps: " + service);
            }
            ServiceQuotas quotas = services.computeIfAbsent(service, ignored -> new ServiceQuotas());
            String resource = method == null ? "racerpc:provider:service:" + service
                    : "racerpc:provider:method:" + service + "#" + method;
            Quota quota = new Quota(resource, config.getQps());
            flowRules.add(quota.rule);
            if (method == null) {
                if (quotas.service != null) throw new IllegalArgumentException("duplicate sentinel rule: " + resource);
                quotas.service = quota;
            } else if (quotas.methods.putIfAbsent(method, quota) != null) {
                throw new IllegalArgumentException("duplicate sentinel rule: " + resource);
            }
        }
        installRules(flowRules);
    }

    /** Register the adapter rules while preserving unrelated application rules. */
    private static synchronized void installRules(List<FlowRule> rules) {
        Set<String> managed = new HashSet<>();
        for (FlowRule rule : rules) managed.add(rule.getResource());
        List<FlowRule> merged = new ArrayList<>();
        for (FlowRule existing : FlowRuleManager.getRules()) {
            if (!managed.contains(existing.getResource())) merged.add(existing);
        }
        merged.addAll(rules);
        FlowRuleManager.loadRules(merged);
    }

    @Override
    public void check(String service, String method, String protocol, Map<String, String> metadata) {
        ServiceQuotas quotas = services.get(service);
        if (quotas == null) return;
        boolean allowed = false;
        try {
            Quota methodQuota = quotas.methods.get(method);
            // A method rejection must not spend the shared service quota.
            if (methodQuota != null) methodQuota.check(quotas.service == null ? EntryType.IN : EntryType.OUT);
            if (quotas.service != null) quotas.service.check(EntryType.IN);
            allowed = true;
        } finally {
            Map<String, String> tags = new HashMap<>();
            tags.put("service", service);
            tags.put("result", allowed ? "allow" : "limit");
            metrics.incrementCounter("rpc_governance_ratelimit_total", tags);
        }
    }

    private static final class ServiceQuotas {
        Quota service;
        final Map<String, Quota> methods = new HashMap<>();
    }

    static final class Quota {
        final FlowRule rule;
        private final Object[] args = {this};

        Quota(String resource, int qps) {
            FlowRule local = new FlowRule(resource).setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(qps);
            local.setControlBehavior(RuleConstant.CONTROL_BEHAVIOR_DEFAULT);
            rule = FlowRuleUtil.buildFlowRuleMap(Collections.singletonList(local)).get(resource).get(0);
        }

        void check(EntryType type) {
            try {
                Entry entry = SphU.entry(rule.getResource(), ResourceTypeConstants.COMMON_RPC, type, args);
                entry.exit(1, args);
            } catch (BlockException blocked) {
                throw new RpcException(RpcErrorCode.LIMIT, "Sentinel admission rejected " + rule.getResource(), blocked);
            }
        }
    }
}
