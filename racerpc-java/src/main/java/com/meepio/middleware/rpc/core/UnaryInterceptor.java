package com.meepio.middleware.rpc.core;

import java.util.Map;

/** Return a per-call completion callback, or null. Hooks may run on different threads. */
@FunctionalInterface
public interface UnaryInterceptor {
    enum Stage { PROVIDER, CLIENT_CALL, CLIENT_ATTEMPT }

    Completion begin(Stage stage, String serviceKey, String method, String protocol,
                     Map<String, String> metadata, Object[] arguments);

    @FunctionalInterface
    interface Completion {
        void finish(Object value, Throwable error, long elapsedNanos);
    }
}
