package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * 负载均衡 SPI。
 * <p>
 * 实现按 {@link #type()} 注册进 {@link LoadBalanceRegistry}，由 rpc.governance.load-balance
 * 或 {@code @RpcReferenced(loadBalance = ...)} 选择。框架自带 random、roundrobin、consistenthash 与 leastactive。
 */
public interface LoadBalance {

    InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation);

    String type();   // random | roundrobin | consistenthash | leastactive

    /**
     * 一次实例调用开始前回调，框架在真正发起调用前触发。
     * <p>
     * 需要感知在途请求数的策略（如 leastactive）在此累加计数，默认空实现。
     */
    default void onCallStart(InstanceInfo instance, Invocation invocation) {
    }

    /**
     * 一次实例调用结束后回调，无论成功、失败或超时都会触发一次。
     */
    default void onCallEnd(InstanceInfo instance, Invocation invocation) {
    }

    /**
     * 排除本次调用中已经失败过的实例后再选择。
     * <p>
     * failover 重试依赖该默认实现换实例；候选为空时返回 null，由调用方决定是否放弃排除。
     */
    default InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation,
                                Set<String> excludedAddresses) {
        if (excludedAddresses == null || excludedAddresses.isEmpty() || invokers == null) {
            return select(invokers, invocation);
        }
        List<InstanceInfo> candidates = new ArrayList<InstanceInfo>(invokers.size());
        for (InstanceInfo instance : invokers) {
            if (!excludedAddresses.contains(instance.address())) {
                candidates.add(instance);
            }
        }
        return select(candidates, invocation);
    }
}
