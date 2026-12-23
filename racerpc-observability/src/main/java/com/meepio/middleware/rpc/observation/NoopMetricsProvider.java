package com.meepio.middleware.rpc.observation;

import java.util.Map;

/**
 * 空实现 MetricsProvider。
 */
public class NoopMetricsProvider implements MetricsProvider {

    @Override
    public void incrementCounter(String name, Map<String, String> tags) { }

    @Override
    public void recordHistogram(String name, long value, Map<String, String> tags) { }

    @Override
    public void setGauge(String name, double value, Map<String, String> tags) { }

    @Override
    public String type() {
        return "noop";
    }
}
