package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 最少活跃调用数负载均衡。
 * <p>
 * 活跃数按“服务 + 方法 + 实例地址”在客户端本地统计，只统计已经发出、尚未收到响应的调用。
 * 活跃数最小的实例优先，平票时按权重随机，权重相同则等概率。计数归零后立即从表中移除，
 * 表大小只与当前在途调用涉及的实例数有关。
 * <p>
 * 活跃数是单客户端视角，多个客户端之间不共享。需要全局视角时应接入服务端指标或治理中心。
 */
public class LeastActiveLoadBalance implements LoadBalance {

    private final RandomLoadBalance tieBreaker = new RandomLoadBalance();
    private final ConcurrentMap<String, AtomicInteger> activeCalls =
            new ConcurrentHashMap<String, AtomicInteger>();

    @Override
    public InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation) {
        if (invokers == null || invokers.isEmpty()) {
            return null;
        }
        if (invokers.size() == 1) {
            return invokers.get(0);
        }
        int least = Integer.MAX_VALUE;
        List<InstanceInfo> candidates = new ArrayList<InstanceInfo>(invokers.size());
        for (InstanceInfo instance : invokers) {
            int active = activeOf(instance, invocation);
            if (active < least) {
                least = active;
                candidates.clear();
                candidates.add(instance);
            } else if (active == least) {
                candidates.add(instance);
            }
        }
        return tieBreaker.select(candidates, invocation);
    }

    @Override
    public void onCallStart(InstanceInfo instance, Invocation invocation) {
        String key = keyOf(instance, invocation);
        activeCalls.compute(key, (k, counter) -> {
            AtomicInteger value = counter == null ? new AtomicInteger() : counter;
            value.incrementAndGet();
            return value;
        });
    }

    @Override
    public void onCallEnd(InstanceInfo instance, Invocation invocation) {
        String key = keyOf(instance, invocation);
        activeCalls.computeIfPresent(key, (k, counter) -> counter.decrementAndGet() <= 0 ? null : counter);
    }

    @Override
    public String type() {
        return "leastactive";
    }

    private int activeOf(InstanceInfo instance, Invocation invocation) {
        AtomicInteger counter = activeCalls.get(keyOf(instance, invocation));
        return counter == null ? 0 : counter.get();
    }

    private static String keyOf(InstanceInfo instance, Invocation invocation) {
        return invocation.getServiceKey() + "#" + invocation.getMethodName() + "#" + instance.address();
    }
}
