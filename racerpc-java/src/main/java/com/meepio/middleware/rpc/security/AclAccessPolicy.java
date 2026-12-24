package com.meepio.middleware.rpc.security;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * 基于主体的服务/方法 ACL。规则字符串支持三种形式：
 * <ul>
 *   <li>{@code *}：全部服务</li>
 *   <li>{@code serviceKey}：整个服务</li>
 *   <li>{@code serviceKey#methodName}：单个方法，方法部分可为 {@code *}</li>
 * </ul>
 * 未配置规则的主体默认拒绝；主体 {@code *} 作为匿名规则匹配任意已认证调用方。
 */
public final class AclAccessPolicy implements AccessPolicy {

    private final Map<String, Set<String>> rulesByPrincipal;

    private AclAccessPolicy(Map<String, Set<String>> rulesByPrincipal) {
        this.rulesByPrincipal = rulesByPrincipal;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public boolean isAllowed(Principal principal, AuthRequest request) {
        String service = request.getServiceKey();
        String method = request.getMethodName();
        if (service == null) {
            return false;
        }
        Set<String> rules = rulesByPrincipal.get(principal.getName());
        if (matches(rules, service, method)) {
            return true;
        }
        // "*" 规则表示对所有已认证主体生效的公共授权。
        return matches(rulesByPrincipal.get("*"), service, method);
    }

    private static boolean matches(Set<String> rules, String service, String method) {
        if (rules == null) {
            return false;
        }
        if (rules.contains("*") || rules.contains(service)) {
            return true;
        }
        return method != null && rules.contains(service + "#" + method);
    }

    public static final class Builder {
        private final Map<String, Set<String>> rules = new LinkedHashMap<String, Set<String>>();

        /** 允许主体访问一条规则；重复添加会累积。 */
        public Builder allow(String principal, String rule) {
            if (principal == null || principal.trim().isEmpty()) {
                throw new IllegalArgumentException("principal is required");
            }
            if (rule == null || rule.trim().isEmpty()) {
                throw new IllegalArgumentException("rule is required");
            }
            rules.computeIfAbsent(principal, key -> new LinkedHashSet<String>()).add(rule);
            return this;
        }

        public AclAccessPolicy build() {
            Map<String, Set<String>> copy = new LinkedHashMap<String, Set<String>>();
            for (Map.Entry<String, Set<String>> entry : rules.entrySet()) {
                copy.put(entry.getKey(), Collections.unmodifiableSet(
                        new LinkedHashSet<String>(entry.getValue())));
            }
            return new AclAccessPolicy(Collections.unmodifiableMap(copy));
        }
    }
}
