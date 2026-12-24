package com.meepio.middleware.rpc.observation;

import java.util.concurrent.ThreadLocalRandom;

/**
 * traceId / spanId 的生成与兜底，四端格式一致：traceId 32 位十六进制，spanId 16 位十六进制。
 */
public final class TraceIds {

    private TraceIds() {
    }

    /** 生成 32 位十六进制 traceId。 */
    public static String newTraceId() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        return String.format("%016x%016x", random.nextLong(), random.nextLong());
    }

    /** 生成 16 位十六进制 spanId。 */
    public static String newSpanId() {
        return String.format("%016x", ThreadLocalRandom.current().nextLong());
    }

    /** 已有值原样返回；缺失时生成 traceId。 */
    public static String orNewTraceId(String traceId) {
        return isBlank(traceId) ? newTraceId() : traceId;
    }

    /** 已有值原样返回；缺失时生成 spanId。 */
    public static String orNewSpanId(String spanId) {
        return isBlank(spanId) ? newSpanId() : spanId;
    }

    public static boolean isBlank(String value) {
        return value == null || value.isEmpty();
    }
}
