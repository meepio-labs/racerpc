package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * 负载均衡 SPI。
 * <p>
 * 实现按 {@link #type()} 注册进 {@link LoadBalanceRegistry}，由 rpc.governance.load-balance
 * 或 {@code @RpcReferenced(loadBalance = ...)} 选择。框架自带 random 与 consistenthash。
 */
public interface LoadBalance {

    InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation);

    String type();   // random | consistenthash | leastactive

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
