package com.meepio.middleware.rpc.governance;

/**
 * 限流 SPI。
 */
public interface RateLimiter {

    /** 尝试获取 permits 个令牌，成功返回 true */
    boolean tryAcquire(String key, int permits);

    String type();   // tokenbucket
}
