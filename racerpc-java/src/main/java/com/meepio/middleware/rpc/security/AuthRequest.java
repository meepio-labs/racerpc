package com.meepio.middleware.rpc.security;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一次待认证调用的只读快照：服务/方法路由、入站协议与调用方声明的身份信息。
 * <p>
 * {@code caller} 来自客户端 attachment，在认证通过前只是声明值，不可作为授权依据。
 */
public final class AuthRequest {

    private final String serviceKey;
    private final String methodName;
    private final String protocol;
    private final String caller;
    private final String token;
    private final Map<String, String> metadata;

    public AuthRequest(String serviceKey, String methodName, String protocol, String caller, String token,
                       Map<String, String> metadata) {
        this.serviceKey = serviceKey;
        this.methodName = methodName;
        this.protocol = protocol;
        this.caller = caller;
        this.token = token;
        this.metadata = metadata == null
                ? Collections.<String, String>emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<String, String>(metadata));
    }

    public String getServiceKey() { return serviceKey; }

    public String getMethodName() { return methodName; }

    public String getProtocol() { return protocol; }

    public String getCaller() { return caller; }

    public String getToken() { return token; }

    public Map<String, String> getMetadata() { return metadata; }

    public String route() {
        return serviceKey == null ? null : serviceKey + "#" + methodName;
    }
}
