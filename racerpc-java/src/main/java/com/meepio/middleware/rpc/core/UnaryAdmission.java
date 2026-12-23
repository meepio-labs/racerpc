package com.meepio.middleware.rpc.core;

import java.util.Map;

/** Called before the shared business queue. Must be nonblocking. Throw RpcException to reject. */
@FunctionalInterface
public interface UnaryAdmission {
    void check(String serviceKey, String method, String protocol, Map<String, String> metadata);
}
