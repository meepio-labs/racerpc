package com.meepio.middleware.rpc.observation;

import org.slf4j.MDC;

/**
 * 默认日志 Provider，向 SLF4J MDC 注入 traceId。
 */
public class DefaultLoggingProvider implements LoggingProvider {

    public static final String MDC_TRACE_ID = "traceId";
    public static final String MDC_SPAN_ID = "spanId";

    @Override
    public void setupMDC(String traceId, String spanId) {
        if (traceId != null) {
            MDC.put(MDC_TRACE_ID, traceId);
        }
        if (spanId != null) {
            MDC.put(MDC_SPAN_ID, spanId);
        }
    }

    @Override
    public void clearMDC() {
        MDC.remove(MDC_TRACE_ID);
        MDC.remove(MDC_SPAN_ID);
    }

    @Override
    public String type() {
        return "default";
    }
}
