package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class LeastActiveLoadBalanceTest {

    private static final String SERVICE_KEY = "default/demo.EchoService:1.0.0";

    private final LeastActiveLoadBalance loadBalance = new LeastActiveLoadBalance();

    @Test
    public void prefersInstanceWithFewestActiveCalls() {
        List<InstanceInfo> invokers = instances(3);
        Invocation invocation = invocation("slow");

        loadBalance.onCallStart(invokers.get(0), invocation);
        loadBalance.onCallStart(invokers.get(0), invocation);
        loadBalance.onCallStart(invokers.get(1), invocation);

        assertEquals(invokers.get(2).address(), loadBalance.select(invokers, invocation).address());
    }

    @Test
    public void releasesCountersWhenCallEnds() {
        List<InstanceInfo> invokers = instances(3);
        Invocation invocation = invocation("slow");

        loadBalance.onCallStart(invokers.get(0), invocation);
        loadBalance.onCallStart(invokers.get(0), invocation);
        loadBalance.onCallStart(invokers.get(1), invocation);
        loadBalance.onCallEnd(invokers.get(0), invocation);
        loadBalance.onCallEnd(invokers.get(0), invocation);
        loadBalance.onCallEnd(invokers.get(1), invocation);

        loadBalance.onCallStart(invokers.get(1), invocation);
        loadBalance.onCallStart(invokers.get(2), invocation);

        assertEquals(invokers.get(0).address(), loadBalance.select(invokers, invocation).address());
    }

    @Test
    public void activeCallsAreScopedByMethod() {
        List<InstanceInfo> invokers = instances(2);
        Invocation slow = invocation("slow");
        Invocation fast = invocation("fast");

        for (int i = 0; i < 5; i++) {
            loadBalance.onCallStart(invokers.get(0), slow);
        }
        loadBalance.onCallStart(invokers.get(1), fast);
        loadBalance.onCallStart(invokers.get(1), fast);

        assertEquals(invokers.get(0).address(), loadBalance.select(invokers, fast).address());
    }

    @Test
    public void tieBreaksByWeight() {
        List<InstanceInfo> invokers = Arrays.asList(
                new InstanceInfo().setServiceKey(SERVICE_KEY).setHost("127.0.0.1").setPort(18881).setWeight(9),
                new InstanceInfo().setServiceKey(SERVICE_KEY).setHost("127.0.0.1").setPort(18882).setWeight(1));
        Invocation invocation = invocation("echo");
        int heavy = 0;

        for (int i = 0; i < 400; i++) {
            if (invokers.get(0).address().equals(loadBalance.select(invokers, invocation).address())) {
                heavy++;
            }
        }

        assertTrue("weight 9 should dominate, heavy=" + heavy, heavy > 250);
    }

    @Test
    public void handlesEmptyAndSingleInstance() {
        assertNull(loadBalance.select(Collections.<InstanceInfo>emptyList(), invocation("echo")));

        List<InstanceInfo> single = instances(1);
        assertEquals(single.get(0).address(), loadBalance.select(single, invocation("echo")).address());
    }

    private static List<InstanceInfo> instances(int count) {
        List<InstanceInfo> invokers = new ArrayList<InstanceInfo>();
        for (int i = 0; i < count; i++) {
            invokers.add(new InstanceInfo().setServiceKey(SERVICE_KEY)
                    .setHost("127.0.0." + (i + 1)).setPort(18888));
        }
        return invokers;
    }

    private static Invocation invocation(String methodName) {
        return new Invocation(SERVICE_KEY, methodName, new Class<?>[]{String.class}, new Object[]{"v"},
                new InvocationContext(), false, InvocationOptions.defaults());
    }
}
