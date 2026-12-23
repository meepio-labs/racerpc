package com.meepio.middleware.rpc.core;

/**
 * serviceKey 工具：group/interface:version
 */
public final class ServiceKeyUtil {

    private ServiceKeyUtil() {
    }

    public static String build(String group, String interfaceName, String version) {
        StringBuilder sb = new StringBuilder();
        sb.append(group == null ? "default" : group).append('/');
        sb.append(interfaceName).append(':');
        sb.append(version == null ? "1.0.0" : version);
        return sb.toString();
    }
}
