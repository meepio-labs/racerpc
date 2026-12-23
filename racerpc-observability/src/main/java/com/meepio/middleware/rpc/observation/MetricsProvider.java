package com.meepio.middleware.rpc.observation;

import java.util.Map;

/**
 * 指标 SPI。默认 Prometheus exporter。
 */
public interface MetricsProvider {

    void incrementCounter(String name, Map<String, String> tags);

    void recordHistogram(String name, long value, Map<String, String> tags);

    void setGauge(String name, double value, Map<String, String> tags);

    String type();   // prometheus | noop
}
