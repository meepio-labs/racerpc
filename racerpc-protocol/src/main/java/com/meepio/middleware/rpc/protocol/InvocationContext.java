package com.meepio.middleware.rpc.protocol;

import java.util.HashMap;
import java.util.Map;

/**
 * 调用上下文：治理元数据在 Runtime 层的统一载体。
 * 双栈通过 ContextMapper 双向映射（自研栈→attachments，gRPC 栈→metadata headers）。
 * <p>
 * 放在 protocol 模块以避免 core/observability 循环依赖。
 */
public class InvocationContext {

    private static final ThreadLocal<InvocationContext> HOLDER = new ThreadLocal<InvocationContext>();

    private String traceId;
    private String spanId;
    private String grayTag;
    private String tenantId;
    private String authToken;
    private String caller;
    private ConsistencyLevel consistencyLevel = ConsistencyLevel.AP;
    private long timeoutMillis;
    private String serviceKey;
    private String methodName;
    private Map<String, String> ext = new HashMap<String, String>();

    public String getTraceId() { return traceId; }
    public InvocationContext setTraceId(String traceId) { this.traceId = traceId; return this; }

    public String getSpanId() { return spanId; }
    public InvocationContext setSpanId(String spanId) { this.spanId = spanId; return this; }

    public String getGrayTag() { return grayTag; }
    public InvocationContext setGrayTag(String grayTag) { this.grayTag = grayTag; return this; }

    public String getTenantId() { return tenantId; }
    public InvocationContext setTenantId(String tenantId) { this.tenantId = tenantId; return this; }

    public String getAuthToken() { return authToken; }
    public InvocationContext setAuthToken(String authToken) { this.authToken = authToken; return this; }

    /** 调用方声明的身份。服务端认证通过后会以 Principal 名称覆盖为可信值。 */
    public String getCaller() { return caller; }
    public InvocationContext setCaller(String caller) { this.caller = caller; return this; }

    public ConsistencyLevel getConsistencyLevel() { return consistencyLevel; }
    public InvocationContext setConsistencyLevel(ConsistencyLevel level) { this.consistencyLevel = level; return this; }

    public long getTimeoutMillis() { return timeoutMillis; }
    public InvocationContext setTimeoutMillis(long timeoutMillis) { this.timeoutMillis = timeoutMillis; return this; }

    public String getServiceKey() { return serviceKey; }
    public InvocationContext setServiceKey(String serviceKey) { this.serviceKey = serviceKey; return this; }

    public String getMethodName() { return methodName; }
    public InvocationContext setMethodName(String methodName) { this.methodName = methodName; return this; }

    public Map<String, String> getExt() { return ext; }
    public InvocationContext putExt(String key, String value) { this.ext.put(key, value); return this; }

    public static InvocationContext current() {
        InvocationContext ctx = HOLDER.get();
        if (ctx == null) {
            ctx = new InvocationContext();
            HOLDER.set(ctx);
        }
        return ctx;
    }

    public static void current(InvocationContext ctx) {
        if (ctx == null) {
            HOLDER.remove();
        } else {
            HOLDER.set(ctx);
        }
    }

    public static void clear() {
        HOLDER.remove();
    }

    public static InvocationContext copy(InvocationContext src) {
        InvocationContext dst = new InvocationContext();
        dst.traceId = src.traceId;
        dst.spanId = src.spanId;
        dst.grayTag = src.grayTag;
        dst.tenantId = src.tenantId;
        dst.authToken = src.authToken;
        dst.caller = src.caller;
        dst.consistencyLevel = src.consistencyLevel;
        dst.timeoutMillis = src.timeoutMillis;
        dst.serviceKey = src.serviceKey;
        dst.methodName = src.methodName;
        dst.ext = new HashMap<String, String>(src.ext);
        return dst;
    }
}
