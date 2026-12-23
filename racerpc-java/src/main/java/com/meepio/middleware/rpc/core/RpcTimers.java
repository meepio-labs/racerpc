package com.meepio.middleware.rpc.core;

import java.util.concurrent.ScheduledThreadPoolExecutor;

final class RpcTimers {
    static final ScheduledThreadPoolExecutor CLIENT = create("rpc-client-timeouts");
    static final ScheduledThreadPoolExecutor SERVER = create("rpc-handler-timeouts");

    private RpcTimers() {}

    private static ScheduledThreadPoolExecutor create(String name) {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, name);
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }
}
