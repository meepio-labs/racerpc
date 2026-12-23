package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.concurrent.CompletableFuture;

/**
 * 单次实例调用动作（由上层 Refer 注入）。
 */
@FunctionalInterface
public interface InvocationAction {

    CompletableFuture<Object> doInvoke(InstanceInfo instance, Invocation invocation);
}
