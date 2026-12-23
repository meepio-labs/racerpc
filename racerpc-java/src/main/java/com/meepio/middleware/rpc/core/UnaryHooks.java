package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcException;
import java.util.*;
import java.util.concurrent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class UnaryHooks {
    private static final Logger log = LoggerFactory.getLogger(UnaryHooks.class);
    private volatile List<UnaryInterceptor> interceptors = Collections.emptyList();

    void set(List<UnaryInterceptor> values) {
        interceptors = Collections.unmodifiableList(new ArrayList<>(values));
    }

    boolean enabled() { return !interceptors.isEmpty(); }

    void begin(UnaryInterceptor.Stage stage, String service, String method, String protocol,
               Map<String, String> metadata, Object[] args, CompletableFuture<Object> outcome) {
        long start = System.nanoTime();
        Map<String, String> readOnly = metadata == null ? Collections.emptyMap() : Collections.unmodifiableMap(metadata);
        for (UnaryInterceptor interceptor : interceptors) {
            if (outcome.isDone()) break;
            UnaryInterceptor.Completion callback = interceptor.begin(stage, service, method, protocol, readOnly, args);
            if (callback != null) outcome.whenComplete((value, error) -> {
                try {
                    callback.finish(value, unwrap(error), System.nanoTime() - start);
                } catch (RuntimeException ignored) {
                    log.warn("RPC completion callback failed", ignored);
                }
            });
        }
    }

    static Throwable unwrap(Throwable error) {
        while ((error instanceof CompletionException || error instanceof ExecutionException) && error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    static String outcome(Throwable error) {
        Throwable cause = unwrap(error);
        if (cause == null) return "success";
        if (cause instanceof RpcException) return ((RpcException) cause).getCode().name();
        if (cause instanceof com.meepio.middleware.rpc.serialize.SerializeException ||
                cause instanceof com.meepio.middleware.rpc.protocol.FrameProtocolException) return "SERIALIZE";
        if (cause instanceof TimeoutException) return "TIMEOUT";
        if (cause instanceof CancellationException || cause instanceof InterruptedException) return "CANCELLED";
        return "UNKNOWN";
    }
}
