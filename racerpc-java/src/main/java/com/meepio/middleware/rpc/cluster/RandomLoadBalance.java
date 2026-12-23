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
        double totalWeight = 0;
        boolean sameWeight = true;
        double firstWeight = weightOf(invokers.get(0));
        for (InstanceInfo ins : invokers) {
            double w = weightOf(ins);
            totalWeight += w;
            if (sameWeight && Double.compare(w, firstWeight) != 0) {
                sameWeight = false;
            }
        }
        if (totalWeight > 0 && !sameWeight) {
            double offset = ThreadLocalRandom.current().nextDouble(totalWeight);
            for (InstanceInfo ins : invokers) {
                offset -= weightOf(ins);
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

    /** 负权重没有实际含义，按 0 处理，避免污染总权重与取值区间。 */
    private static double weightOf(InstanceInfo instance) {
        return Math.max(0.0d, instance.getWeight());
    }
}
