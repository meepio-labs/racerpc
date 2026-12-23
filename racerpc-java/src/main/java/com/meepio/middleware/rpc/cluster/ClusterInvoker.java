package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * 容错策略 SPI。
 */
public interface ClusterInvoker {

    CompletableFuture<Object> invoke(List<InstanceInfo> invokers,
                                     Invocation invocation,
                                     InvocationAction action);

    String type();   // failover | failfast | failsafe | forking
}
