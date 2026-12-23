package com.meepio.middleware.rpc.cluster;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 按 {@link LoadBalance#type()} 管理负载均衡实现，把配置里的策略名解析成具体实现。
 * <p>
 * 策略名大小写不敏感。默认实现取第一个注册的实现，Spring Starter 保证应用自定义 Bean
 * 排在内置实现之前，因此自定义 Bean 仍然整体替代默认实现。未知策略名回落默认实现并打
 * WARN（配置里沿用的 random 除外，此时属于自定义实现整体替换），配置写错可从启动日志发现。
 */
public final class LoadBalanceRegistry {

    private static final Logger log = LoggerFactory.getLogger(LoadBalanceRegistry.class);

    private final Map<String, LoadBalance> implementations;
    private final LoadBalance defaultLoadBalance;

    public LoadBalanceRegistry(Collection<LoadBalance> loadBalances) {
        Map<String, LoadBalance> byType = new LinkedHashMap<String, LoadBalance>();
        LoadBalance first = null;
        if (loadBalances != null) {
            for (LoadBalance loadBalance : loadBalances) {
                if (loadBalance == null) {
                    continue;
                }
                String type = normalize(loadBalance.type());
                if (type.isEmpty()) {
                    throw new IllegalArgumentException(
                            "LoadBalance type must not be empty: " + loadBalance.getClass().getName());
                }
                LoadBalance previous = byType.put(type, loadBalance);
                if (previous != null && previous != loadBalance) {
                    throw new IllegalStateException("duplicate LoadBalance type '" + type + "': "
                            + previous.getClass().getName() + " and " + loadBalance.getClass().getName());
                }
                if (first == null) {
                    first = loadBalance;
                }
            }
        }
        if (byType.isEmpty()) {
            throw new IllegalStateException("no LoadBalance implementation registered");
        }
        this.implementations = Collections.unmodifiableMap(byType);
        this.defaultLoadBalance = first;
    }

    /**
     * @param type 配置的策略名；null 或空串表示默认策略
     */
    public LoadBalance resolve(String type) {
        String normalized = normalize(type);
        if (normalized.isEmpty()) {
            return defaultLoadBalance;
        }
        LoadBalance loadBalance = implementations.get(normalized);
        if (loadBalance != null) {
            return loadBalance;
        }
        // random 是配置默认值：应用自定义实现替换默认 Bean 时，这里没有 random 属于预期情况
        if (!"random".equals(normalized)) {
            log.warn("unknown load balance type '{}', available {}, fallback to '{}'",
                    type, implementations.keySet(), defaultLoadBalance.type());
        }
        return defaultLoadBalance;
    }

    public LoadBalance getDefault() {
        return defaultLoadBalance;
    }

    public Set<String> types() {
        return implementations.keySet();
    }

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
