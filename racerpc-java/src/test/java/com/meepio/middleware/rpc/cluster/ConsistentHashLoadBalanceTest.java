package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class ConsistentHashLoadBalanceTest {

    private static final String SERVICE_KEY = "default/demo.EchoService:1.0.0";

    private final ConsistentHashLoadBalance loadBalance = new ConsistentHashLoadBalance();

    @Test
    public void sameArgumentsAlwaysHitSameInstance() {
        List<InstanceInfo> invokers = instances(3);
        String expected = loadBalance.select(invokers, invocation("order-42")).address();

        for (int i = 0; i < 20; i++) {
            assertEquals(expected, loadBalance.select(invokers, invocation("order-42")).address());
        }
    }

    @Test
    public void differentArgumentsSpreadOverInstances() {
        List<InstanceInfo> invokers = instances(3);
        Set<String> selected = new HashSet<String>();

        for (int i = 0; i < 30; i++) {
            InstanceInfo instance = loadBalance.select(invokers, invocation("order-" + i));
            selected.add(instance.address());
        }

        assertTrue("expected more than one instance, got " + selected, selected.size() > 1);
        for (String address : selected) {
            assertTrue(address, addresses(invokers).contains(address));
        }
    }

    @Test
    public void selectionIsStableAcrossLoadBalanceInstances() {
        List<InstanceInfo> invokers = instances(3);

        for (int i = 0; i < 10; i++) {
            Invocation invocation = invocation("order-" + i);
            assertEquals(loadBalance.select(invokers, invocation).address(),
                    new ConsistentHashLoadBalance().select(invokers, invocation).address());
        }
    }

    @Test
    public void membershipChangeKeepsSelectingLiveInstance() {
        List<InstanceInfo> invokers = instances(3);
        InstanceInfo removed = invokers.remove(2);

        for (int i = 0; i < 10; i++) {
            InstanceInfo instance = loadBalance.select(invokers, invocation("order-" + i));
            assertTrue(instance.address(), addresses(invokers).contains(instance.address()));
            assertTrue(!removed.address().equals(instance.address()));
        }
    }

    @Test
    public void handlesEmptyAndSingleInstance() {
        assertNull(loadBalance.select(Collections.<InstanceInfo>emptyList(), invocation("k")));

        List<InstanceInfo> single = instances(1);
        assertEquals(single.get(0).address(), loadBalance.select(single, invocation("k")).address());
    }

    @Test
    public void reorderedInstanceListReusesCachedRing() throws Exception {
        List<InstanceInfo> invokers = instances(3);
        loadBalance.select(invokers, invocation("k"));
        Object before = selectorOf("echo");

        List<InstanceInfo> reordered = new ArrayList<InstanceInfo>(invokers);
        Collections.reverse(reordered);
        assertEquals(loadBalance.select(invokers, invocation("k")).address(),
                loadBalance.select(reordered, invocation("k")).address());

        assertSame("instance order must not rebuild the ring", before, selectorOf("echo"));
    }

    @Test
    public void weightChangeRebuildsRing() throws Exception {
        List<InstanceInfo> invokers = instances(2);
        loadBalance.select(invokers, invocation("k"));
        Object before = selectorOf("echo");

        invokers.get(0).setWeight(5);
        loadBalance.select(invokers, invocation("k"));

        assertNotSame(before, selectorOf("echo"));
    }

    @Test
    public void arrayArgumentsHashByContent() {
        List<InstanceInfo> invokers = instances(3);
        Set<String> selected = new HashSet<String>();

        for (int i = 0; i < 20; i++) {
            selected.add(loadBalance.select(invokers, arrayInvocation(new int[]{1, 2})).address());
        }

        assertEquals("equal arrays must map to one instance: " + selected, 1, selected.size());
    }

    @Test
    public void concurrentSelectionAgreesOnSingleOwner() throws Exception {
        final List<InstanceInfo> invokers = instances(3);
        final String expected = loadBalance.select(invokers, invocation("k")).address();
        final Set<String> results = Collections.synchronizedSet(new HashSet<String>());
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            for (int i = 0; i < 8; i++) {
                pool.submit(() -> {
                    start.await();
                    for (int j = 0; j < 100; j++) {
                        results.add(loadBalance.select(invokers, invocation("k")).address());
                    }
                    return null;
                });
            }
            start.countDown();
        } finally {
            pool.shutdown();
            assertTrue("workers did not finish", pool.awaitTermination(10, TimeUnit.SECONDS));
        }

        assertEquals(Collections.singleton(expected), results);
    }

    @SuppressWarnings("unchecked")
    private Object selectorOf(String methodName) throws Exception {
        Field field = ConsistentHashLoadBalance.class.getDeclaredField("selectors");
        field.setAccessible(true);
        Map<String, Object> selectors = (Map<String, Object>) field.get(loadBalance);
        return selectors.get(SERVICE_KEY + "." + methodName);
    }

    private static Invocation arrayInvocation(int[] args) {
        return new Invocation(SERVICE_KEY, "echo", new Class<?>[]{int[].class}, new Object[]{args},
                new InvocationContext(), false, InvocationOptions.defaults());
    }

    private static List<InstanceInfo> instances(int count) {
        List<InstanceInfo> invokers = new ArrayList<InstanceInfo>();
        for (int i = 0; i < count; i++) {
            invokers.add(new InstanceInfo().setServiceKey(SERVICE_KEY)
                    .setHost("127.0.0." + (i + 1)).setPort(18888));
        }
        return invokers;
    }

    private static List<String> addresses(List<InstanceInfo> invokers) {
        List<String> addresses = new ArrayList<String>();
        for (InstanceInfo instance : invokers) {
            addresses.add(instance.address());
        }
        return addresses;
    }

    private static Invocation invocation(Object... args) {
        return new Invocation(SERVICE_KEY, "echo", new Class<?>[]{String.class}, args,
                new InvocationContext(), false, InvocationOptions.defaults());
    }
}
