package com.meepio.middleware.rpc.governance;

/**
 * 熔断 SPI。Consumer 端滑动窗口统计错误率/RT，超阈值熔断 + 半恢复探测。
 */
public interface CircuitBreaker {

    /** 是否放行请求 */
    boolean allowRequest(String key);

    void onSuccess(String key, long costMs);

    void onError(String key, long costMs, Throwable t);

    /** 当前熔断状态（CLOSED/OPEN/HALF_OPEN），用于指标上报。 */
    CircuitState state(String key);

    /** One admission and its corresponding completion, including async completions on other threads. */
    interface Permit {
        void finish(long costMs, Throwable failure);
        default void ignore() { }
    }

    /** Returns null for a short circuit. Existing SPI implementations retain their admission semantics. */
    default Permit acquire(String key) {
        if (!allowRequest(key)) return null;
        return (cost, failure) -> {
            if (failure == null) onSuccess(key, cost);
            else onError(key, cost, failure);
        };
    }

    String type();   // slidingwindow
}
