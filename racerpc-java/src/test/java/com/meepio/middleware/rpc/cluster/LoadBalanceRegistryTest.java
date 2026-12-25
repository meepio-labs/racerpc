package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

public class LoadBalanceRegistryTest {

    @Test
    public void resolvesConfiguredTypeIgnoringCase() {
        LoadBalanceRegistry registry = new LoadBalanceRegistry(Arrays.<LoadBalance>asList(
                new RandomLoadBalance(), new ConsistentHashLoadBalance()));

        assertEquals("consistenthash", registry.resolve("consistentHash").type());
        assertEquals("random", registry.resolve(" RANDOM ").type());
    }

    @Test
    public void blankTypeUsesFirstRegisteredImplementation() {
        LoadBalanceRegistry registry = new LoadBalanceRegistry(Arrays.<LoadBalance>asList(
                new RandomLoadBalance(), new ConsistentHashLoadBalance()));

        assertEquals("random", registry.resolve(null).type());
        assertEquals("random", registry.resolve("").type());
    }

    @Test
    public void singleCustomImplementationTakesOverUnknownConfiguredType() {
        LoadBalance custom = new LoadBalance() {
            @Override
            public InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation) {
                return null;
            }

            @Override
            public String type() {
                return "custom";
            }
        };
        LoadBalanceRegistry registry = new LoadBalanceRegistry(Collections.singletonList(custom));

        assertSame(custom, registry.resolve("random"));
        assertSame(custom, registry.resolve("custom"));
    }

    @Test
    public void unknownTypeFallsBackToDefaultAndKeepsAvailableTypes() {
        LoadBalanceRegistry registry = new LoadBalanceRegistry(Arrays.<LoadBalance>asList(
                new RandomLoadBalance(), new ConsistentHashLoadBalance()));

        assertEquals("random", registry.resolve("no-such-strategy").type());
        assertEquals(2, registry.types().size());
    }

    @Test
    public void leastActiveIsResolvedCaseInsensitively() {
        LeastActiveLoadBalance leastActive = new LeastActiveLoadBalance();
        LoadBalanceRegistry registry = new LoadBalanceRegistry(Arrays.<LoadBalance>asList(
                new RandomLoadBalance(), leastActive));

        assertSame(leastActive, registry.resolve("LeastActive"));
    }

    @Test
    public void roundRobinIsResolvedCaseInsensitively() {
        RoundRobinLoadBalance roundRobin = new RoundRobinLoadBalance();
        LoadBalanceRegistry registry = new LoadBalanceRegistry(Arrays.<LoadBalance>asList(
                new RandomLoadBalance(), roundRobin));

        assertSame(roundRobin, registry.resolve("RoundRobin"));
    }

    @Test(expected = IllegalStateException.class)
    public void duplicateTypeIsRejected() {
        new LoadBalanceRegistry(Arrays.<LoadBalance>asList(
                new RandomLoadBalance(), new RandomLoadBalance()));
    }

    @Test(expected = IllegalStateException.class)
    public void emptyRegistryIsRejected() {
        new LoadBalanceRegistry(Collections.<LoadBalance>emptyList());
    }
}
