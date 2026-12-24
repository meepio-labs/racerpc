package com.meepio.middleware.rpc.governance.provider;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.governance.RateLimiter;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.Serializer;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.core.SafeMetrics;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.observation.MetricsRegistry;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Provider 端限流过滤器：包裹上层 onFrame 回调，在 handleFrame 之前按 serviceKey 限流。
 * <p>
 * 限流命中时直接回写 LIMIT 错误响应，不进入业务线程池，避免过载。
 * serviceKey 从入站帧 attachments 读取（ContextMapper 在 fromAttachments 阶段提取，
 * 这里为了早判限流，直接从 attachments 取 ATTACH_SERVICE_KEY）。
 */
public class RateLimitFilter implements Consumer<Frame> {

    private final RateLimiter rateLimiter;
    private final Consumer<Frame> delegate;
    private final SerializerFactory serializerFactory;
    private final Function<Frame, Void> rejectWriter;
    private volatile MetricsProvider metrics = new SafeMetrics(MetricsRegistry.get());

    public RateLimitFilter(RateLimiter rateLimiter, Consumer<Frame> delegate,
                           SerializerFactory serializerFactory,
                           Function<Frame, Void> rejectWriter) {
        this.rateLimiter = rateLimiter;
        this.delegate = delegate;
        this.serializerFactory = serializerFactory;
        this.rejectWriter = rejectWriter;
    }

    public void setMetricsProvider(MetricsProvider metrics) {
        this.metrics = new SafeMetrics(metrics == null ? MetricsRegistry.get() : metrics);
    }

    private static Map<String, String> tags(String service, String result) {
        Map<String, String> m = new LinkedHashMap<String, String>();
        m.put("service", service);
        m.put("result", result);
        return m;
    }

    @Override
    public void accept(Frame frame) {
        // 仅对 REQUEST / STREAM_OPEN 限流；响应帧不限流
        FrameType t = frame.getFrameType();
        if (t != FrameType.REQUEST && t != FrameType.STREAM_OPEN) {
            delegate.accept(frame);
            return;
        }
        String serviceKey = frame.getAttachment(com.meepio.middleware.rpc.protocol.ProtocolConstants.ATTACH_SERVICE_KEY);
        if (serviceKey == null) {
            // 没有 serviceKey 兜底放行，避免误杀
            delegate.accept(frame);
            return;
        }
        if (!rateLimiter.tryAcquire(serviceKey, 1)) {
            metrics.incrementCounter("rpc_governance_ratelimit_total", tags(serviceKey, "limit"));
            // 限流：回写 LIMIT 错误响应
            if (rejectWriter != null) {
                try {
                    SerializeType st = frame.getSerializeType();
                    Serializer serializer = serializerFactory.get(st);
                    RpcResponse resp = RpcResponse.error(RpcErrorCode.LIMIT.name(),
                            "rate limited for " + serviceKey);
                    byte[] body = serializer.serialize(resp);
                    Frame reject = frame.response(t == FrameType.STREAM_OPEN
                            ? FrameType.STREAM_RST : FrameType.RESPONSE).setBody(body);
                    reject.addAttachment("error", resp.getErrorMessage());
                    rejectWriter.apply(reject);
                } catch (Exception ignored) {
                    // 序列化失败也无法回写，丢弃即可
                }
            }
            return;
        }
        metrics.incrementCounter("rpc_governance_ratelimit_total", tags(serviceKey, "allow"));
        delegate.accept(frame);
    }
}
