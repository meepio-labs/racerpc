package com.meepio.middleware.rpc.observation;

import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;

import java.lang.reflect.Method;

/**
 * SkyWalking TraceProvider 适配实现。
 * <p>
 * 设计取舍：SkyWalking 的 toolkit（apm-toolkit-trace）通过 Java agent 在运行期增强，
 * 编译期不强制依赖。本实现用反射调用 {@code org.apache.skywalking.apm.toolkit.trace.TraceContext}
 * 的 traceId() / segmentId() API，agent 在场则取真实 trace；agent 不在场则回退到
 * InvocationContext 自带的 traceId（由上游注入或本框架生成）。
 * <p>
 * 这样 racerpc-observability 模块不强依赖 SkyWalking jar，可在任意环境编译；运行期只要
 * 类路径或 agent 提供 toolkit 类，即自动接入。
 */
public class SkyWalkingTraceProvider implements TraceProvider {

    private static final String SW_TRACE_CONTEXT = "org.apache.skywalking.apm.toolkit.trace.TraceContext";

    private final Method traceIdMethod;
    private final Method segmentIdMethod;
    private volatile boolean toolkitAvailable;

    public SkyWalkingTraceProvider() {
        this.traceIdMethod = load(SW_TRACE_CONTEXT, "traceId");
        this.segmentIdMethod = load(SW_TRACE_CONTEXT, "segmentId");
        this.toolkitAvailable = traceIdMethod != null;
    }

    private static Method load(String className, String method) {
        try {
            Class<?> clazz = Class.forName(className);
            return clazz.getMethod(method);
        } catch (Throwable t) {
            return null;
        }
    }

    @Override
    public TraceSpan startSpan(String name) {
        String traceId = currentSkyWalkingTraceId();
        // 若 SW agent 在场且当前有 trace，则 traceId 来自 SW；否则用 InvocationContext 兜底
        if (traceId == null) {
            InvocationContext ctx = InvocationContext.current();
            traceId = ctx.getTraceId();
        }
        final String tid = traceId;
        return new TraceSpan() {
            private Throwable error;
            @Override
            public void tag(String key, String value) {
                // toolkit tag 通过 agent 增强 @Trace 方法生效，这里仅记录到 InvocationContext.ext
                if (key != null && value != null) {
                    InvocationContext.current().putExt("sw.tag." + key, value);
                }
            }
            @Override
            public void record(Throwable t) {
                this.error = t;
            }
            @Override
            public void close() {
                if (error != null && tid != null) {
                    InvocationContext.current().putExt("sw.error", error.getClass().getSimpleName());
                }
            }
        };
    }

    /** 取当前 SkyWalking traceId，agent 不在场返回 null */
    public String currentSkyWalkingTraceId() {
        if (!toolkitAvailable || traceIdMethod == null) {
            return null;
        }
        try {
            Object id = traceIdMethod.invoke(null);
            // TraceContext.traceId() 返回 "SegmentId@GlobalTraceId" 或空串
            String s = id == null ? null : id.toString();
            if (s != null && s.isEmpty()) {
                return null;
            }
            return s;
        } catch (Throwable t) {
            return null;
        }
    }

    /** 取当前 SkyWalking segmentId */
    public String currentSkyWalkingSegmentId() {
        if (!toolkitAvailable || segmentIdMethod == null) {
            return null;
        }
        try {
            Object id = segmentIdMethod.invoke(null);
            return id == null ? null : (id.toString().isEmpty() ? null : id.toString());
        } catch (Throwable t) {
            return null;
        }
    }

    public boolean isToolkitAvailable() {
        return toolkitAvailable;
    }

    @Override
    public String type() {
        return "skywalking";
    }
}
