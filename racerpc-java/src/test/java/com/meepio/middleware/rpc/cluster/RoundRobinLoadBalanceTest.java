package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class RoundRobinLoadBalanceTest {

    private static final String SERVICE_KEY = "default/demo.EchoService:1.0.0";

    private final RoundRobinLoadBalance loadBalance = new RoundRobinLoadBalance();

    @Test
    public void cyclesThroughInstancesInOrder() {
        List<InstanceInfo> invokers = instances(3);
        Invocation invocation = invocation(SERVICE_KEY, "echo");

        for (int i = 0; i < 6; i++) {
            assertEquals(invokers.get(i % 3).address(), loadBalance.select(invokers, invocation).address());
        }
    }

    @Test
    public void countersAreScopedByServiceKey() {
        List<InstanceInfo> invokers = instances(2);
        Invocation first = invocation("default/demo.FirstService:1.0.0", "echo");
        Invocation second = invocation("default/demo.SecondService:1.0.0", "echo");

        assertEquals(invokers.get(0).address(), loadBalance.select(invokers, first).address());
        assertEquals(invokers.get(0).address(), loadBalance.select(invokers, second).address());
        assertEquals(invokers.get(1).address(), loadBalance.select(invokers, first).address());
        assertEquals(invokers.get(1).address(), loadBalance.select(invokers, second).address());
    }

    @Test
    public void nullServiceKeySharesFallbackCounter() {
        List<InstanceInfo> invokers = instances(2);
        Invocation invocation = invocation(null, "echo");

        assertEquals(invokers.get(0).address(), loadBalance.select(invokers, invocation).address());
        assertEquals(invokers.get(1).address(), loadBalance.select(invokers, invocation).address());
        assertEquals(invokers.get(0).address(), loadBalance.select(invokers, null).address());
    }

    @Test
    public void handlesEmptyAndSingleInstance() {
        assertNull(loadBalance.select(null, invocation(SERVICE_KEY, "echo")));
        assertNull(loadBalance.select(Collections.<InstanceInfo>emptyList(), invocation(SERVICE_KEY, "echo")));

        List<InstanceInfo> single = instances(1);
        assertEquals(single.get(0).address(),
                loadBalance.select(single, invocation(SERVICE_KEY, "echo")).address());
    }

    @Test
    public void concurrentSelectionStaysWithinInvokers() throws Exception {
        final List<InstanceInfo> invokers = instances(4);
        final Invocation invocation = invocation(SERVICE_KEY, "echo");
        final int threads = 8;
        final int callsPerThread = 2000;
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(threads);
        final AtomicBoolean failed = new AtomicBoolean(false);
        final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                pool.execute(() -> {
                    try {
                        start.await();
                        for (int j = 0; j < callsPerThread; j++) {
                            InstanceInfo selected = loadBalance.select(invokers, invocation);
                            if (selected == null || !invokers.contains(selected)) {
                                failure.compareAndSet(null,
                                        new AssertionError("selected an instance outside the candidate list"));
                                failed.set(true);
                                return;
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        failure.compareAndSet(null, e);
                        failed.set(true);
                    } catch (Throwable t) {
                        // 线程池会吞掉任务异常，这里显式记录，避免断言通过但选择过程其实已经抛错。
                        failure.compareAndSet(null, t);
                        failed.set(true);
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue("selection tasks did not finish", done.await(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
        assertTrue("concurrent selection failed: " + failure.get(), !failed.get());
    }

    private static List<InstanceInfo> instances(int count) {
        List<InstanceInfo> invokers = new ArrayList<InstanceInfo>();
        for (int i = 0; i < count; i++) {
            invokers.add(new InstanceInfo().setServiceKey(SERVICE_KEY)
                    .setHost("127.0.0." + (i + 1)).setPort(18888));
        }
        return invokers;
    }

    private static Invocation invocation(String serviceKey, String methodName) {
        return new Invocation(serviceKey, methodName, new Class<?>[]{String.class}, new Object[]{"v"},
                new InvocationContext(), false, InvocationOptions.defaults());
    }
}
