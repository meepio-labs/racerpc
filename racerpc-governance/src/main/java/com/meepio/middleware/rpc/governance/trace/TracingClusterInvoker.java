package com.meepio.middleware.rpc.governance.trace;

import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.Invocation;
import com.meepio.middleware.rpc.cluster.InvocationAction;
import com.meepio.middleware.rpc.observation.SkyWalkingTraceProvider;
import com.meepio.middleware.rpc.observation.TraceIds;
import com.meepio.middleware.rpc.observation.TraceProvider;
import com.meepio.middleware.rpc.observation.TraceSpan;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Consumer 端链路追踪装饰器：调用前后开启/关闭 span，把 traceId/spanId 注入 InvocationContext
 * （经 DefaultContextMapper 透传到 attachments，跨服务串联）。
 * <p>
 * traceId 优先沿用上游注入；否则若 TraceProvider 是 SkyWalkingTraceProvider 且 agent 在场，
 * 取 SW traceId；都没有则本框架生成 32 位十六进制 traceId 与 16 位十六进制 spanId，与其他 SDK 一致。
 * <p>
 * 与 CircuitBreakerInvoker 一样是装饰器，可与任意 ClusterInvoker 组合，与容错策略正交。
 */
public class TracingClusterInvoker implements ClusterInvoker {

    private final ClusterInvoker delegate;
    private final TraceProvider traceProvider;

    public TracingClusterInvoker(ClusterInvoker delegate, TraceProvider traceProvider) {
        this.delegate = delegate;
        this.traceProvider = traceProvider;
    }

    @Override
    public CompletableFuture<Object> invoke(final List<InstanceInfo> invokers,
                                            final Invocation invocation,
                                            final InvocationAction action) {
        InvocationContext ctx = invocation.getContext();
        if (TraceIds.isBlank(ctx.getTraceId())) {
            if (traceProvider instanceof SkyWalkingTraceProvider) {
                String sw = ((SkyWalkingTraceProvider) traceProvider).currentSkyWalkingTraceId();
                if (sw != null) {
                    ctx.setTraceId(sw);
                }
            }
            ctx.setTraceId(TraceIds.orNewTraceId(ctx.getTraceId()));
        }
        ctx.setSpanId(TraceIds.orNewSpanId(ctx.getSpanId()));

        final TraceSpan span = startSpan(invocation);

        final CompletableFuture<Object> result = delegate.invoke(invokers, invocation, action);
        return result.whenComplete((v, err) -> {
            endSpan(span, err);
        });
    }

    /** 钩子异常降级为“不采集”，不影响调用结果。 */
    private TraceSpan startSpan(Invocation invocation) {
        try {
            TraceSpan span = traceProvider.startSpan(
                    invocation.getServiceKey() + "#" + invocation.getMethodName());
            if (span != null) {
                span.tag("serviceKey", invocation.getServiceKey());
                span.tag("method", invocation.getMethodName());
            }
            return span;
        } catch (RuntimeException failed) {
            return null;
        }
    }

    private void endSpan(TraceSpan span, Throwable error) {
        if (span == null) {
            return;
        }
        try {
            if (error != null) {
                span.record(error);
            }
            span.close();
        } catch (RuntimeException ignored) {
            // 追踪实现自身出错不能影响调用结果
        }
    }

    @Override
    public String type() {
        return delegate.type() + "+trace";
    }
}
