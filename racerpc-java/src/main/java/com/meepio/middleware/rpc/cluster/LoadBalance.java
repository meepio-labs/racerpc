package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;

/**
 * 负载均衡 SPI。
 */
public interface LoadBalance {

    InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation);

    String type();   // random | consistenthash | leastactive
}
