package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.concurrent.CompletableFuture;

/**
 * 为一次实例调用登记与释放负载均衡的活跃计数。
 * <p>
 * 调用同步抛出异常、返回空 future、正常完成或异常完成，计数都必须且只能释放一次。
 */
final class TrackedInvocation {

    private TrackedInvocation() {
    }

    static CompletableFuture<Object> invoke(LoadBalance loadBalance, InstanceInfo instance,
                                            Invocation invocation, InvocationAction action) {
        loadBalance.onCallStart(instance, invocation);
        CompletableFuture<Object> future;
        try {
            future = action.doInvoke(instance, invocation);
        } catch (RuntimeException | Error error) {
            loadBalance.onCallEnd(instance, invocation);
            throw error;
        }
        if (future == null) {
            loadBalance.onCallEnd(instance, invocation);
            throw new IllegalStateException("invocation action returned null future: "
                    + invocation.getServiceKey());
        }
        return future.whenComplete((value, error) -> loadBalance.onCallEnd(instance, invocation));
    }
}
