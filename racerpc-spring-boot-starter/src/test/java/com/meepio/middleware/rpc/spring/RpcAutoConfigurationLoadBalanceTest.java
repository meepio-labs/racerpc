package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.cluster.LoadBalance;
import com.meepio.middleware.rpc.cluster.LoadBalanceRegistry;
import com.meepio.middleware.rpc.cluster.RandomLoadBalance;
import org.junit.Test;

import java.util.Collections;

import static org.junit.Assert.assertEquals;

public class RpcAutoConfigurationLoadBalanceTest {

    @Test
    public void registeredBuiltInsIncludeRoundRobin() {
        LoadBalanceRegistry registry = new RpcAutoConfiguration().loadBalanceRegistry(
                Collections.<LoadBalance>singletonList(new RandomLoadBalance()));

        assertEquals("roundrobin", registry.resolve("roundrobin").type());
        assertEquals("consistenthash", registry.resolve("consistenthash").type());
        assertEquals("leastactive", registry.resolve("leastactive").type());
    }
}
