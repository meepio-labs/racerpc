package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;

import java.util.Map;

/**
 * InvocationContext 与协议载体的双向映射。
 * 自研栈 <-> Frame.attachments；gRPC 栈由 grpc 模块的子实现处理 metadata。
 */
public class DefaultContextMapper implements ContextMapper {

    @Override
    public Map<String, String> toAttachments(InvocationContext ctx) {
        java.util.HashMap<String, String> map = new java.util.HashMap<String, String>();
        if (ctx.getTraceId() != null) map.put(ProtocolConstants.ATTACH_TRACE_ID, ctx.getTraceId());
        if (ctx.getSpanId() != null) map.put(ProtocolConstants.ATTACH_SPAN_ID, ctx.getSpanId());
        if (ctx.getGrayTag() != null) map.put(ProtocolConstants.ATTACH_GRAY_TAG, ctx.getGrayTag());
        if (ctx.getTenantId() != null) map.put(ProtocolConstants.ATTACH_TENANT_ID, ctx.getTenantId());
        if (ctx.getAuthToken() != null) map.put(ProtocolConstants.ATTACH_AUTH_TOKEN, ctx.getAuthToken());
        if (ctx.getCaller() != null) map.put(ProtocolConstants.ATTACH_CALLER, ctx.getCaller());
        if (ctx.getServiceKey() != null) map.put(ProtocolConstants.ATTACH_SERVICE_KEY, ctx.getServiceKey());
        if (ctx.getMethodName() != null) map.put(ProtocolConstants.ATTACH_METHOD_NAME, ctx.getMethodName());
        map.put("consistencyLevel", ctx.getConsistencyLevel().name());
        map.put("timeoutMillis", String.valueOf(ctx.getTimeoutMillis()));
        if (ctx.getExt() != null) map.putAll(ctx.getExt());
        return map;
    }

    @Override
    public InvocationContext fromAttachments(Map<String, String> attachments) {
        InvocationContext ctx = new InvocationContext();
        if (attachments == null) return ctx;
        ctx.setTraceId(attachments.get(ProtocolConstants.ATTACH_TRACE_ID));
        ctx.setSpanId(attachments.get(ProtocolConstants.ATTACH_SPAN_ID));
        ctx.setGrayTag(attachments.get(ProtocolConstants.ATTACH_GRAY_TAG));
        ctx.setTenantId(attachments.get(ProtocolConstants.ATTACH_TENANT_ID));
        ctx.setAuthToken(attachments.get(ProtocolConstants.ATTACH_AUTH_TOKEN));
        ctx.setCaller(attachments.get(ProtocolConstants.ATTACH_CALLER));
        ctx.setServiceKey(attachments.get(ProtocolConstants.ATTACH_SERVICE_KEY));
        ctx.setMethodName(attachments.get(ProtocolConstants.ATTACH_METHOD_NAME));
        String cl = attachments.get("consistencyLevel");
        if (cl != null) {
            ctx.setConsistencyLevel(com.meepio.middleware.rpc.protocol.ConsistencyLevel.valueOf(cl));
        }
        String to = attachments.get("timeoutMillis");
        if (to != null) {
            try { ctx.setTimeoutMillis(Long.parseLong(to)); } catch (NumberFormatException ignored) {}
        }
        // 其余 key 一律作为扩展上下文保留：跨语言透传的自定义 metadata 在 Java 端
        // 通过 InvocationContext.getExt() 可读，与 Go/Node/Python 的 metadata 视图一致。
        for (Map.Entry<String, String> entry : attachments.entrySet()) {
            if (!KNOWN_KEYS.contains(entry.getKey())) {
                ctx.putExt(entry.getKey(), entry.getValue());
            }
        }
        return ctx;
    }

    private static final java.util.Set<String> KNOWN_KEYS = new java.util.HashSet<String>(java.util.Arrays.asList(
            ProtocolConstants.ATTACH_TRACE_ID,
            ProtocolConstants.ATTACH_SPAN_ID,
            ProtocolConstants.ATTACH_GRAY_TAG,
            ProtocolConstants.ATTACH_TENANT_ID,
            ProtocolConstants.ATTACH_AUTH_TOKEN,
            ProtocolConstants.ATTACH_CALLER,
            ProtocolConstants.ATTACH_SERVICE_KEY,
            ProtocolConstants.ATTACH_METHOD_NAME,
            "consistencyLevel",
            "timeoutMillis"));
}
