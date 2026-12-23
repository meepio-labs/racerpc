package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class RandomLoadBalanceTest {

    private static final String SERVICE_KEY = "default/demo.EchoService:1.0.0";

    private final RandomLoadBalance loadBalance = new RandomLoadBalance();

    @Test
    public void fractionalWeightsBiasSelection() {
        List<InstanceInfo> invokers = Arrays.asList(instance(18881, 0.5d), instance(18882, 1.0d));
        int rounds = 900;
        int heavier = 0;

        for (int i = 0; i < rounds; i++) {
            if ("127.0.0.1:18882".equals(loadBalance.select(invokers, invocation()).address())) {
                heavier++;
            }
        }

        assertTrue("expected weight 1.0 to dominate weight 0.5, picked " + heavier + "/" + rounds,
                heavier > 500);
    }

    @Test
    public void zeroWeightIsSkippedWhenPositiveWeightExists() {
        List<InstanceInfo> invokers = Arrays.asList(instance(18883, 0.0d), instance(18884, 2.0d));

        for (int i = 0; i < 300; i++) {
            assertEquals("127.0.0.1:18884", loadBalance.select(invokers, invocation()).address());
        }
    }

    @Test
    public void negativeWeightIsTreatedAsZero() {
        List<InstanceInfo> invokers = Arrays.asList(instance(18887, -1.0d), instance(18888, 2.0d));

        for (int i = 0; i < 300; i++) {
            assertEquals("127.0.0.1:18888", loadBalance.select(invokers, invocation()).address());
        }
    }

    @Test
    public void equalFractionalWeightsSpreadAcrossInstances() {
        List<InstanceInfo> invokers = Arrays.asList(instance(18885, 0.5d), instance(18886, 0.5d));
        Set<String> selected = new HashSet<String>();

        for (int i = 0; i < 300; i++) {
            selected.add(loadBalance.select(invokers, invocation()).address());
        }

        assertEquals(2, selected.size());
    }

    @Test
    public void allZeroWeightsFallBackToUniform() {
        List<InstanceInfo> invokers = Arrays.asList(instance(18889, 0.0d), instance(18890, 0.0d));
        Set<String> selected = new HashSet<String>();

        for (int i = 0; i < 300; i++) {
            selected.add(loadBalance.select(invokers, invocation()).address());
        }

        assertEquals(2, selected.size());
    }

    @Test
    public void singleInstanceIsReturnedEvenWithZeroWeight() {
        List<InstanceInfo> invokers = Arrays.asList(instance(18891, 0.0d));

        assertEquals("127.0.0.1:18891", loadBalance.select(invokers, invocation()).address());
    }

    private static InstanceInfo instance(int port, double weight) {
        return new InstanceInfo().setServiceKey(SERVICE_KEY)
                .setHost("127.0.0.1").setPort(port).setWeight(weight);
    }

    private static Invocation invocation() {
        return new Invocation(SERVICE_KEY, "echo", new Class<?>[]{String.class}, new Object[]{"x"},
                new InvocationContext(), false, InvocationOptions.defaults());
    }
}
