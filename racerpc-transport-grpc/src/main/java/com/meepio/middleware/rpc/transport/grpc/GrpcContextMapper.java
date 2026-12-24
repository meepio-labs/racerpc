package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;

import java.util.HashMap;
import java.util.Map;

/**
 * InvocationContext ↔ gRPC metadata headers 双栈映射。
 * <p>
 * 自研栈走 Frame.attachments（DefaultContextMapper）；gRPC 栈可走 HTTP/2 metadata headers。
 * gRPC metadata header 命名约束：小写、ASCII，二进制值需加 -bin 后缀并 Base64。
 * 这里我们约定所有治理元数据都是字符串，前缀 {@code x-rpc-}，与自研 attachments key 一一对应。
 * <p>
 * 双栈映射一致性由 GrpcContextConformanceTest 校验：同一个 InvocationContext 经
 * DefaultContextMapper→attachments 与 GrpcContextMapper→metadata 互转后，语义等价。
 */
public class GrpcContextMapper {

    /** metadata header 前缀 */
    public static final String HEADER_PREFIX = "x-rpc-";

    public static final String H_TRACE_ID = HEADER_PREFIX + ProtocolConstants.ATTACH_TRACE_ID;
    public static final String H_SPAN_ID = HEADER_PREFIX + ProtocolConstants.ATTACH_SPAN_ID;
    public static final String H_GRAY_TAG = HEADER_PREFIX + ProtocolConstants.ATTACH_GRAY_TAG;
    public static final String H_TENANT_ID = HEADER_PREFIX + ProtocolConstants.ATTACH_TENANT_ID;
    public static final String H_AUTH_TOKEN = HEADER_PREFIX + ProtocolConstants.ATTACH_AUTH_TOKEN;
    public static final String H_CALLER = HEADER_PREFIX + ProtocolConstants.ATTACH_CALLER;
    public static final String H_SERVICE_KEY = HEADER_PREFIX + ProtocolConstants.ATTACH_SERVICE_KEY;
    public static final String H_METHOD_NAME = HEADER_PREFIX + ProtocolConstants.ATTACH_METHOD_NAME;
    public static final String H_CONSISTENCY = HEADER_PREFIX + "consistencylevel";
    public static final String H_TIMEOUT = HEADER_PREFIX + "timeoutmillis";

    /** InvocationContext -> metadata headers */
    public Map<String, String> toMetadata(InvocationContext ctx) {
        Map<String, String> m = new HashMap<String, String>();
        if (ctx == null) return m;
        if (ctx.getTraceId() != null) m.put(H_TRACE_ID, ctx.getTraceId());
        if (ctx.getSpanId() != null) m.put(H_SPAN_ID, ctx.getSpanId());
        if (ctx.getGrayTag() != null) m.put(H_GRAY_TAG, ctx.getGrayTag());
        if (ctx.getTenantId() != null) m.put(H_TENANT_ID, ctx.getTenantId());
        if (ctx.getAuthToken() != null) m.put(H_AUTH_TOKEN, ctx.getAuthToken());
        if (ctx.getCaller() != null) m.put(H_CALLER, ctx.getCaller());
        if (ctx.getServiceKey() != null) m.put(H_SERVICE_KEY, ctx.getServiceKey());
        if (ctx.getMethodName() != null) m.put(H_METHOD_NAME, ctx.getMethodName());
        m.put(H_CONSISTENCY, ctx.getConsistencyLevel().name());
        m.put(H_TIMEOUT, String.valueOf(ctx.getTimeoutMillis()));
        if (ctx.getExt() != null) {
            for (Map.Entry<String, String> e : ctx.getExt().entrySet()) {
                m.put(HEADER_PREFIX + "ext-" + e.getKey(), e.getValue());
            }
        }
        return m;
    }

    /** metadata headers -> InvocationContext */
    public InvocationContext fromMetadata(Map<String, String> metadata) {
        InvocationContext ctx = new InvocationContext();
        if (metadata == null) return ctx;
        ctx.setTraceId(metadata.get(H_TRACE_ID));
        ctx.setSpanId(metadata.get(H_SPAN_ID));
        ctx.setGrayTag(metadata.get(H_GRAY_TAG));
        ctx.setTenantId(metadata.get(H_TENANT_ID));
        ctx.setAuthToken(metadata.get(H_AUTH_TOKEN));
        ctx.setCaller(metadata.get(H_CALLER));
        ctx.setServiceKey(metadata.get(H_SERVICE_KEY));
        ctx.setMethodName(metadata.get(H_METHOD_NAME));
        String cl = metadata.get(H_CONSISTENCY);
        if (cl != null) {
            try { ctx.setConsistencyLevel(ConsistencyLevel.valueOf(cl)); } catch (IllegalArgumentException ignored) {}
        }
        String to = metadata.get(H_TIMEOUT);
        if (to != null) {
            try { ctx.setTimeoutMillis(Long.parseLong(to)); } catch (NumberFormatException ignored) {}
        }
        // ext-* 还原
        for (Map.Entry<String, String> e : metadata.entrySet()) {
            if (e.getKey().startsWith(HEADER_PREFIX + "ext-")) {
                ctx.putExt(e.getKey().substring((HEADER_PREFIX + "ext-").length()), e.getValue());
            }
        }
        return ctx;
    }
}
