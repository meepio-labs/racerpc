package com.meepio.middleware.rpc.observation;

/**
 * 链路追踪 SPI。traceId/spanId 经协议 attachments 透传，跨服务串联。
 * 默认 NoopTraceProvider，SkyWalking 等实现按需引入。
 */
public interface TraceProvider {

    TraceSpan startSpan(String name);

    String type();   // skywalking | zipkin | otlp | noop
}
