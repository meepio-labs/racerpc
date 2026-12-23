package com.meepio.middleware.rpc.governance;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 令牌桶限流。每个 key 独立桶，按令牌生成速率补充，桶满则溢出。
 * <p>
 * 算法：记录上次补充时间与当前令牌数，每次 tryAcquire 时按时间差补充令牌（上限 capacity），
 * 再尝试扣减。原子操作保证线程安全。
 */
public class TokenBucketRateLimiter implements RateLimiter {

    private final long defaultCapacity;       // 桶容量
    private final long refillRatePerSecond;   // 每秒补充令牌数
    private final ConcurrentMap<String, Bucket> buckets = new ConcurrentHashMap<String, Bucket>();

    public TokenBucketRateLimiter(long capacity, long refillRatePerSecond) {
        this.defaultCapacity = capacity;
        this.refillRatePerSecond = refillRatePerSecond;
    }

    @Override
    public boolean tryAcquire(String key, int permits) {
        Bucket bucket = buckets.computeIfAbsent(key,
                k -> new Bucket(defaultCapacity, refillRatePerSecond));
        return bucket.tryAcquire(permits);
    }

    @Override
    public String type() {
        return "tokenbucket";
    }

    static class Bucket {
        private final long capacity;
        private final long refillRatePerSecond;
        private final AtomicLong tokens;
        private volatile long lastRefillNanos;

        Bucket(long capacity, long refillRatePerSecond) {
            this.capacity = capacity;
            this.refillRatePerSecond = refillRatePerSecond;
            this.tokens = new AtomicLong(capacity);
            this.lastRefillNanos = System.nanoTime();
        }

        boolean tryAcquire(int permits) {
            refill();
            while (true) {
                long current = tokens.get();
                if (current < permits) {
                    return false;
                }
                if (tokens.compareAndSet(current, current - permits)) {
                    return true;
                }
            }
        }

        private void refill() {
            long now = System.nanoTime();
            long last = lastRefillNanos;
            long elapsedNanos = now - last;
            if (elapsedNanos <= 0) {
                return;
            }
            long add = (elapsedNanos * refillRatePerSecond) / 1_000_000_000L;
            if (add <= 0) {
                return;
            }
            // 只有一个线程能推进 lastRefillNanos
            if (compareLast(last, now)) {
                long current = tokens.get();
                long newTokens = Math.min(capacity, current + add);
                tokens.set(newTokens);
            }
        }

        private synchronized boolean compareLast(long expected, long update) {
            if (lastRefillNanos == expected) {
                lastRefillNanos = update;
                return true;
            }
            return false;
        }
    }
}
