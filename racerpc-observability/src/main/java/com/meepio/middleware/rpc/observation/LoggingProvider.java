package com.meepio.middleware.rpc.observation;

/**
 * 日志 SPI，向 MDC 注入 traceId。
 */
public interface LoggingProvider {

    void setupMDC(String traceId, String spanId);

    void clearMDC();

    String type();
}
