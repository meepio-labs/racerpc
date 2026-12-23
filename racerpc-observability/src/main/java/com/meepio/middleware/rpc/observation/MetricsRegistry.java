package com.meepio.middleware.rpc.observation;

/**
 * 进程级 MetricsProvider 全局持有者。
 * <p>
 * RpcServer / RpcClient 默认从这里取 MetricsProvider（未设置时返回 {@link NoopMetricsProvider}），
 * 业务启动时调用 {@link #set(MetricsProvider)} 注入 {@link PrometheusMetricsProvider} 即可全局生效。
 * 也可对单个 Server/Client 实例显式 setMetrics 覆盖。
 */
public final class MetricsRegistry {

    private static volatile MetricsProvider instance = new NoopMetricsProvider();

    private MetricsRegistry() {
    }

    public static MetricsProvider get() {
        return instance;
    }

    public static void set(MetricsProvider provider) {
        instance = provider == null ? new NoopMetricsProvider() : provider;
    }
}
