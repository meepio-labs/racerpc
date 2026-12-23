package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.observation.MetricsProvider;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.LoggerFactory;

/** Keep a failing exporter from breaking admission accounting or changing an RPC result. */
public final class SafeMetrics implements MetricsProvider {
    private final MetricsProvider delegate;
    private final AtomicBoolean reported = new AtomicBoolean();

    public SafeMetrics(MetricsProvider delegate) { this.delegate = delegate; }

    private void report(RuntimeException failure) {
        if (reported.compareAndSet(false, true)) {
            LoggerFactory.getLogger(SafeMetrics.class).warn("RPC metrics provider failed", failure);
        }
    }

    @Override
    public void incrementCounter(String name, Map<String, String> tags) {
        try { delegate.incrementCounter(name, tags); } catch (RuntimeException e) { report(e); }
    }

    @Override
    public void recordHistogram(String name, long nanos, Map<String, String> tags) {
        try { delegate.recordHistogram(name, nanos, tags); } catch (RuntimeException e) { report(e); }
    }

    @Override
    public void setGauge(String name, double value, Map<String, String> tags) {
        try { delegate.setGauge(name, value, tags); } catch (RuntimeException e) { report(e); }
    }

    @Override
    public String type() { return delegate.type(); }
}
