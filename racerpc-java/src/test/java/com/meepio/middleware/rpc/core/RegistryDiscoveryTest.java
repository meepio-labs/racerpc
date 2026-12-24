package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryException;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Java Consumer 服务发现缓存：首用订阅、推送刷新、失败降级与关闭退订。 */
public class RegistryDiscoveryTest {

    private static final String KEY = "default/demo.EchoService:1.0.0";

    @Test
    public void subscribesOnceAndServesLocalSnapshot() {
        FakeRegistry registry = new FakeRegistry();
        registry.instances = Collections.singletonList(instance("127.0.0.1", 9001, "native"));
        RegistryDiscovery discovery = new RegistryDiscovery(registry);

        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(1, registry.subscribeCalls.get());
        assertEquals(0, registry.listCalls.get());
        discovery.close();
    }

    @Test
    public void notificationRefreshesCacheWithoutQueryingRegistry() {
        FakeRegistry registry = new FakeRegistry();
        registry.instances = Collections.singletonList(instance("127.0.0.1", 9001, "native"));
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        assertEquals(9001, discovery.listInstances(KEY).get(0).getPort());

        registry.push(java.util.Arrays.asList(
                instance("10.0.0.1", 9101, "native"), instance("10.0.0.2", 9102, "native")));
        assertEquals(2, discovery.listInstances(KEY).size());
        assertEquals(0, registry.listCalls.get());

        registry.push(Collections.<InstanceInfo>emptyList());
        assertTrue(discovery.listInstances(KEY).isEmpty());
        assertEquals(0, registry.listCalls.get());
        discovery.close();
    }

    @Test
    public void seedsFromListWhenRegistryDoesNotPushOnSubscribe() {
        FakeRegistry registry = new FakeRegistry();
        registry.notifyOnSubscribe = false;
        registry.instances = Collections.singletonList(instance("127.0.0.1", 9001, "native"));
        RegistryDiscovery discovery = new RegistryDiscovery(registry);

        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(1, registry.listCalls.get());
        assertEquals(1, registry.subscribeCalls.get());
        discovery.close();
    }

    @Test
    public void fallsBackToDirectListWhenSubscribeFailsAndRetriesLater() {
        FakeRegistry registry = new FakeRegistry();
        registry.failSubscribe = true;
        registry.instances = Collections.singletonList(instance("127.0.0.1", 9001, "native"));
        RegistryDiscovery discovery = new RegistryDiscovery(registry, 0L);

        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(2, registry.subscribeCalls.get());
        assertEquals(2, registry.listCalls.get());

        registry.failSubscribe = false;
        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(3, registry.subscribeCalls.get());
        assertEquals(2, registry.listCalls.get());
        discovery.close();
    }

    @Test
    public void filtersCachedInstancesByProtocol() {
        FakeRegistry registry = new FakeRegistry();
        registry.instances = java.util.Arrays.asList(
                instance("127.0.0.1", 9001, "native"),
                instance("127.0.0.1", 9002, "grpc-standard"),
                instance("127.0.0.1", 9003, null));
        RegistryDiscovery discovery = new RegistryDiscovery(registry);

        assertEquals(2, discovery.listInstances(KEY, "native").size());
        assertEquals(1, discovery.listInstances(KEY, "grpc-standard").size());
        assertEquals(0, discovery.listInstances(KEY, "thrift").size());
        assertEquals(1, registry.subscribeCalls.get());
        discovery.close();
    }

    @Test
    public void closeUnsubscribesAndStopsCaching() {
        FakeRegistry registry = new FakeRegistry();
        registry.instances = Collections.singletonList(instance("127.0.0.1", 9001, "native"));
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        assertEquals(1, discovery.listInstances(KEY).size());

        discovery.close();
        assertEquals(1, registry.listenerUnsubscribeCalls.get());

        assertEquals(1, discovery.listInstances(KEY).size());
        assertEquals(1, registry.subscribeCalls.get());
        assertEquals(1, registry.listCalls.get());
    }

    @Test
    public void closeDoesNotDetachOtherSubscribers() {
        FakeRegistry registry = new FakeRegistry();
        registry.instances = Collections.singletonList(instance("127.0.0.1", 9001, "native"));
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        assertEquals(1, discovery.listInstances(KEY).size());

        final AtomicInteger externalEvents = new AtomicInteger();
        registry.subscribe(KEY, SubscribeOptions.defaultInstance(), (key, instances) ->
                externalEvents.incrementAndGet());
        assertEquals(2, registry.listenerCount());
        externalEvents.set(0);

        discovery.close();
        assertEquals(1, registry.listenerCount());
        registry.push(Collections.singletonList(instance("10.0.0.1", 9101, "native")));
        assertEquals(1, externalEvents.get());
    }

    @Test
    public void concurrentFirstUseSubscribesOnlyOnce() throws Exception {
        final FakeRegistry registry = new FakeRegistry();
        registry.instances = Collections.singletonList(instance("127.0.0.1", 9001, "native"));
        final RegistryDiscovery discovery = new RegistryDiscovery(registry);
        final int threads = 16;
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                pool.execute(() -> {
                    try {
                        start.await(5, TimeUnit.SECONDS);
                        assertEquals(1, discovery.listInstances(KEY).size());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertEquals(1, registry.subscribeCalls.get());
        } finally {
            pool.shutdownNow();
            discovery.close();
        }
    }

    private static InstanceInfo instance(String host, int port, String transportType) {
        return new InstanceInfo().setServiceKey(KEY).setHost(host).setPort(port)
                .setTransportType(transportType).setWeight(1);
    }

    private static final class FakeRegistry implements Registry {

        private volatile List<InstanceInfo> instances = new ArrayList<InstanceInfo>();
        private volatile boolean notifyOnSubscribe = true;
        private volatile boolean failSubscribe;
        private final List<NotifyListener> listeners = new CopyOnWriteArrayList<NotifyListener>();
        private final AtomicInteger subscribeCalls = new AtomicInteger();
        private final AtomicInteger unsubscribeCalls = new AtomicInteger();
        private final AtomicInteger listenerUnsubscribeCalls = new AtomicInteger();
        private final AtomicInteger listCalls = new AtomicInteger();

        @Override
        public void register(InstanceInfo instance, RegisterOptions opts) {
        }

        @Override
        public void unregister(InstanceInfo instance) {
        }

        @Override
        public void subscribe(String serviceKey, SubscribeOptions opts, NotifyListener notifyListener) {
            subscribeCalls.incrementAndGet();
            if (failSubscribe) {
                throw new RegistryException("subscribe failed");
            }
            listeners.add(notifyListener);
            if (notifyOnSubscribe) {
                notifyListener.notify(serviceKey, new ArrayList<InstanceInfo>(instances));
            }
        }

        @Override
        public void unsubscribe(String serviceKey) {
            unsubscribeCalls.incrementAndGet();
            listeners.clear();
        }

        @Override
        public void unsubscribe(String serviceKey, NotifyListener notifyListener) {
            listenerUnsubscribeCalls.incrementAndGet();
            listeners.remove(notifyListener);
        }

        @Override
        public List<InstanceInfo> list(String serviceKey) {
            listCalls.incrementAndGet();
            return new ArrayList<InstanceInfo>(instances);
        }

        @Override
        public void close() {
        }

        void push(List<InstanceInfo> next) {
            instances = new ArrayList<InstanceInfo>(next);
            for (NotifyListener listener : listeners) {
                listener.notify(KEY, new ArrayList<InstanceInfo>(next));
            }
        }

        int listenerCount() {
            return listeners.size();
        }
    }
}
