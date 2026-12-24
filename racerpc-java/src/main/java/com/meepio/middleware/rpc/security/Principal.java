package com.meepio.middleware.rpc.security;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** 认证通过后的调用方身份。{@code name} 是服务端信任的主体标识，可写入日志与审计。 */
public final class Principal {

    private final String name;
    private final Map<String, String> attributes;

    public Principal(String name) {
        this(name, Collections.<String, String>emptyMap());
    }

    public Principal(String name, Map<String, String> attributes) {
        if (name == null || name.trim().isEmpty()) {
            throw new IllegalArgumentException("principal name is required");
        }
        this.name = name;
        this.attributes = attributes == null
                ? Collections.<String, String>emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<String, String>(attributes));
    }

    public String getName() { return name; }

    public Map<String, String> getAttributes() { return attributes; }

    @Override
    public String toString() { return name; }
}
