package com.meepio.middleware.rpc.governance.trace;

import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.Invocation;
import com.meepio.middleware.rpc.cluster.InvocationAction;
import com.meepio.middleware.rpc.observation.SkyWalkingTraceProvider;
import com.meepio.middleware.rpc.observation.TraceProvider;
import com.meepio.middleware.rpc.observation.TraceSpan;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Consumer 端链路追踪装饰器：调用前后开启/关闭 span，把 traceId/spanId 注入 InvocationContext
 * （经 DefaultContextMapper 透传到 attachments，跨服务串联）。
 * <p>
 * traceId 优先沿用上游注入；否则若 TraceProvider 是 SkyWalkingTraceProvider 且 agent 在场，
 * 取 SW traceId；都没有则本框架生成。spanId 进程内自增（生产应接 SW segmentId）。
 * <p>
 * 与 CircuitBreakerInvoker 一样是装饰器，可与任意 ClusterInvoker 组合，与容错策略正交。
 */
public class TracingClusterInvoker implements ClusterInvoker {

    private final ClusterInvoker delegate;
    private final TraceProvider traceProvider;
    private final AtomicLong spanSeq = new AtomicLong(0);

    public TracingClusterInvoker(ClusterInvoker delegate, TraceProvider traceProvider) {
        this.delegate = delegate;
        this.traceProvider = traceProvider;
    }

    @Override
    public CompletableFuture<Object> invoke(final List<InstanceInfo> invokers,
                                            final Invocation invocation,
                                            final InvocationAction action) {
        InvocationContext ctx = invocation.getContext();
        if (ctx.getTraceId() == null || ctx.getTraceId().isEmpty()) {
            if (traceProvider instanceof SkyWalkingTraceProvider) {
                String sw = ((SkyWalkingTraceProvider) traceProvider).currentSkyWalkingTraceId();
                if (sw != null) {
                    ctx.setTraceId(sw);
                }
            }
            if (ctx.getTraceId() == null || ctx.getTraceId().isEmpty()) {
                ctx.setTraceId(genTraceId());
            }
        }
        if (ctx.getSpanId() == null || ctx.getSpanId().isEmpty()) {
            ctx.setSpanId("span-" + spanSeq.incrementAndGet());
        }

        final TraceSpan span = traceProvider.startSpan(
                invocation.getServiceKey() + "#" + invocation.getMethodName());
        span.tag("serviceKey", invocation.getServiceKey());
        span.tag("method", invocation.getMethodName());

        final CompletableFuture<Object> result = delegate.invoke(invokers, invocation, action);
        return result.whenComplete((v, err) -> {
            if (err != null) {
                span.record(err);
            }
            span.close();
        });
    }

    private String genTraceId() {
        return "trace-" + Long.toHexString(System.currentTimeMillis()) + "-" + spanSeq.incrementAndGet();
    }

    @Override
    public String type() {
        return delegate.type() + "+trace";
    }
}
