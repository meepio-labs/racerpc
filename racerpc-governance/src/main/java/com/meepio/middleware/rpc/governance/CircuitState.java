package com.meepio.middleware.rpc.governance;

/**
 * 熔断状态。
 */
public enum CircuitState {
    /** 关闭：正常放行请求 */
    CLOSED,
    /** 打开：拒绝所有请求 */
    OPEN,
    /** 半开：放行探测请求，成功则恢复，失败则重新打开 */
    HALF_OPEN
}
