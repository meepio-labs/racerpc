package com.meepio.middleware.rpc.governance;

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** A bounded, time-bucketed error-rate window and one half-open probe per key. */
public class SlidingWindowCircuitBreaker implements CircuitBreaker {
    private static final int BUCKETS = 16;
    private final double threshold;
    private final long windowMillis;
    private final long cooldownMillis;
    private final int minRequests;
    private final long bucketMillis;
    private final LongSupplier clock;
    private final ConcurrentMap<String, Window> windows = new ConcurrentHashMap<>();

    public SlidingWindowCircuitBreaker(double threshold, long windowMillis, long cooldownMillis, int minRequests) {
        this(threshold, windowMillis, cooldownMillis, minRequests,
                () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()));
    }

    SlidingWindowCircuitBreaker(double threshold, long windowMillis, long cooldownMillis,
                                int minRequests, LongSupplier clock) {
        if (!(threshold > 0 && threshold <= 1) || windowMillis <= 0 || cooldownMillis <= 0 || minRequests <= 0) {
            throw new IllegalArgumentException("circuit requires threshold in (0,1] and positive window, cooldown and minimum requests");
        }
        this.threshold = threshold;
        this.windowMillis = windowMillis;
        this.cooldownMillis = cooldownMillis;
        this.minRequests = minRequests;
        this.clock = clock;
        this.bucketMillis = 1 + (windowMillis - 1) / BUCKETS;
    }

    private Window window(String key) {
        return windows.computeIfAbsent(key, ignored -> new Window());
    }

    @Override
    public Permit acquire(String key) {
        Window w = window(key);
        synchronized (w) {
            if (!admit(w)) return null;
            long generation = w.generation;
            return new Permit() {
                private boolean completed;
                private void complete(boolean success, boolean ignored) {
                    synchronized (w) {
                        if (completed || generation != w.generation) return;
                        completed = true;
                        record(w, success, ignored);
                    }
                }
                public void finish(long costMs, Throwable failure) { complete(failure == null, false); }
                public void ignore() { complete(false, true); }
            };
        }
    }

    // Legacy split callbacks cannot identify the generation of an individual request.
    @Override
    public boolean allowRequest(String key) {
        Window w = window(key);
        synchronized (w) { return admit(w); }
    }

    private boolean admit(Window w) {
        if (w.state == CircuitState.CLOSED) return true;
        if (w.state == CircuitState.HALF_OPEN || clock.getAsLong() - w.openedAt < cooldownMillis) return false;
        w.state = CircuitState.HALF_OPEN;
        w.generation++;
        return true;
    }

    @Override
    public void onSuccess(String key, long costMs) {
        Window w = window(key);
        synchronized (w) { record(w, true, false); }
    }

    @Override
    public void onError(String key, long costMs, Throwable failure) {
        Window w = window(key);
        synchronized (w) { record(w, false, false); }
    }

    // All admission and completion transitions for this key hold the same window lock.
    private void record(Window w, boolean success, boolean ignored) {
        long now = clock.getAsLong();
        if (w.state == CircuitState.OPEN) return;
        if (w.state == CircuitState.HALF_OPEN) {
            if (ignored) {
                // Reuse the elapsed cooldown so another eligible probe may enter immediately.
                w.state = CircuitState.OPEN;
            } else if (success) {
                w.state = CircuitState.CLOSED;
                Arrays.fill(w.counts, 0);
            } else {
                w.state = CircuitState.OPEN;
                w.openedAt = now;
            }
            w.generation++;
            return;
        }
        if (ignored) return;
        long tick = Math.floorDiv(now, bucketMillis);
        int slot = (int) Math.floorMod(tick, (long) BUCKETS);
        if (w.counts[slot] == 0 || w.ticks[slot] != tick) {
            w.ticks[slot] = tick;
            w.counts[slot] = 0;
            w.errors[slot] = 0;
        }
        w.counts[slot]++;
        if (!success) w.errors[slot]++;
        long total = 0, errors = 0;
        for (int i = 0; i < BUCKETS; i++) {
            if (w.counts[i] > 0 && now - w.ticks[i] * bucketMillis < windowMillis) {
                total += w.counts[i];
                errors += w.errors[i];
            }
        }
        if (total >= minRequests && (double) errors / total >= threshold) {
            w.state = CircuitState.OPEN;
            w.openedAt = now;
            w.generation++;
        }
    }

    @Override public String type() { return "slidingwindow"; }
    @Override public CircuitState state(String key) { return window(key).state; }

    private static class Window {
        volatile CircuitState state = CircuitState.CLOSED;
        long generation, openedAt;
        final long[] ticks = new long[BUCKETS];
        final long[] counts = new long[BUCKETS];
        final long[] errors = new long[BUCKETS];
    }
}
