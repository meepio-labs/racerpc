package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 轮询负载均衡。
 * <p>
 * 每个服务键维护独立的调用序号，请求按实例列表顺序依次落到下一个实例。计数只存在客户端本地，
 * 多个客户端之间不共享，实例权重不参与轮询。实例列表顺序由注册中心返回顺序决定，
 * 列表重排会改变后续请求的落点。
 */
public class RoundRobinLoadBalance implements LoadBalance {

    private final ConcurrentMap<String, AtomicLong> sequences =
            new ConcurrentHashMap<String, AtomicLong>();

    @Override
    public InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation) {
        if (invokers == null || invokers.isEmpty()) {
            return null;
        }
        int size = invokers.size();
        if (size == 1) {
            return invokers.get(0);
        }
        String key = invocation == null || invocation.getServiceKey() == null
                ? "" : invocation.getServiceKey();
        AtomicLong sequence = sequences.computeIfAbsent(key, k -> new AtomicLong());
        // 序号溢出后仍要得到非负下标，直接对负数取模会让索引越界。
        long index = sequence.getAndIncrement() & Long.MAX_VALUE;
        return invokers.get((int) (index % size));
    }

    @Override
    public String type() {
        return "roundrobin";
    }
}
