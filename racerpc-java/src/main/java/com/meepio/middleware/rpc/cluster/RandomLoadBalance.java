package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 加权随机负载均衡（默认）。
 */
public class RandomLoadBalance implements LoadBalance {

    @Override
    public InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation) {
        if (invokers == null || invokers.isEmpty()) {
            return null;
        }
        if (invokers.size() == 1) {
            return invokers.get(0);
        }
        int totalWeight = 0;
        boolean sameWeight = true;
        int firstWeight = invokers.get(0).getWeight();
        for (InstanceInfo ins : invokers) {
            int w = ins.getWeight();
            totalWeight += w;
            if (sameWeight && w != firstWeight) {
                sameWeight = false;
            }
        }
        if (totalWeight > 0 && !sameWeight) {
            int offset = ThreadLocalRandom.current().nextInt(totalWeight);
            for (InstanceInfo ins : invokers) {
                offset -= ins.getWeight();
                if (offset < 0) {
                    return ins;
                }
            }
        }
        return invokers.get(ThreadLocalRandom.current().nextInt(invokers.size()));
    }

    @Override
    public String type() {
        return "random";
    }
}
