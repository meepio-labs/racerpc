package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Failfast：调用失败立即报错（幂等性差的写操作默认）。
 */
public class FailfastClusterInvoker implements ClusterInvoker {

    private final LoadBalance loadBalance;

    public FailfastClusterInvoker(LoadBalance loadBalance) {
        this.loadBalance = loadBalance;
    }

    @Override
    public CompletableFuture<Object> invoke(List<InstanceInfo> invokers,
                                            Invocation invocation,
                                            InvocationAction action) {
        InstanceInfo selected = loadBalance.select(invokers, invocation);
        if (selected == null) {
            CompletableFuture<Object> f = new CompletableFuture<Object>();
            f.completeExceptionally(new com.meepio.middleware.rpc.RpcException(
                    com.meepio.middleware.rpc.RpcErrorCode.NO_PROVIDER,
                    "no provider for " + invocation.getServiceKey()));
            return f;
        }
        return TrackedInvocation.invoke(loadBalance, selected, invocation, action);
    }

    @Override
    public String type() {
        return "failfast";
    }
}
