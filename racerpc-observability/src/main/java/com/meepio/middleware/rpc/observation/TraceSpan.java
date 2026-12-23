package com.meepio.middleware.rpc.observation;

/**
 * 链路追踪 Span。
 */
public interface TraceSpan extends AutoCloseable {

    void tag(String key, String value);

    void record(Throwable t);

    @Override
    void close();
}
