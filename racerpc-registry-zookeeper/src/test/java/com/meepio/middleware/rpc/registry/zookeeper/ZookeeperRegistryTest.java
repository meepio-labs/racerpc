package com.meepio.middleware.rpc.registry.zookeeper;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryFactory;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.test.TestingServer;
import org.apache.curator.retry.RetryOneTime;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * ZooKeeper 注册、订阅与摘除的端到端测试，使用嵌入式 ZooKeeper。
 */
public class ZookeeperRegistryTest {

    private static final String SERVICE_KEY = "default/com.example.OrderService:1.0.0";

    private TestingServer server;
    private ZookeeperRegistry registry;

    @Before
    public void setUp() throws Exception {
        server = new TestingServer(true);
        RegistryConfig config = new RegistryConfig()
                .setType("zookeeper")
                .setAddress(server.getConnectString())
                .setExtra(extra());
        registry = new ZookeeperRegistry(config);
    }

    @After
    public void tearDown() throws Exception {
        if (registry != null) {
            registry.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    public void factoryIsDiscoverableThroughSpi() {
        RegistryFactory factory = new ZookeeperRegistryFactory();
        assertEquals("zookeeper", factory.type());
        assertNotNull(getClass().getClassLoader().getResource(
                "META-INF/rpc/com.meepio.middleware.rpc.registry.RegistryFactory"));
    }

    @Test
    public void registerSubscribeAndUnregister() throws Exception {
        InstanceInfo first = instance("127.0.0.1", 19001, 1.0d);
        InstanceInfo second = instance("127.0.0.1", 19002, 2.0d);
        registry.register(first, RegisterOptions.defaultInstance());
        registry.register(second, RegisterOptions.defaultInstance());

        List<InstanceInfo> listed = registry.list(SERVICE_KEY);
        assertEquals(2, listed.size());
        assertEquals("127.0.0.1:19001", listed.get(0).address());
        assertEquals(2.0d, listed.get(1).getWeight(), 0.0001d);

        BlockingQueue<List<InstanceInfo>> events = new LinkedBlockingQueue<List<InstanceInfo>>();
        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), new NotifyListener() {
            @Override
            public void notify(String serviceKey, List<InstanceInfo> instances) {
                events.add(instances);
            }
        });
        assertEquals(2, awaitSize(events, 2).size());

        InstanceInfo third = instance("127.0.0.1", 19003, 1.0d);
        registry.register(third, RegisterOptions.defaultInstance());
        assertEquals(3, awaitSize(events, 3).size());

        registry.unregister(third);
        assertEquals(2, awaitSize(events, 2).size());
        assertEquals(2, registry.list(SERVICE_KEY).size());
    }

    @Test
    public void subscriptionsShareWatchAndUnsubscribeIndependently() throws Exception {
        BlockingQueue<List<InstanceInfo>> firstEvents =
                new LinkedBlockingQueue<List<InstanceInfo>>();
        BlockingQueue<List<InstanceInfo>> secondEvents =
                new LinkedBlockingQueue<List<InstanceInfo>>();
        NotifyListener first = new QueueNotifyListener(firstEvents);
        NotifyListener second = new QueueNotifyListener(secondEvents);

        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), first);
        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), second);
        assertEquals(0, awaitSize(firstEvents, 0).size());
        assertEquals(0, awaitSize(secondEvents, 0).size());

        registry.register(instance("127.0.0.1", 19031, 1.0d), RegisterOptions.defaultInstance());
        assertEquals(1, awaitSize(firstEvents, 1).size());
        assertEquals(1, awaitSize(secondEvents, 1).size());

        registry.unsubscribe(SERVICE_KEY, first);
        registry.register(instance("127.0.0.1", 19032, 1.0d), RegisterOptions.defaultInstance());
        assertEquals(2, awaitSize(secondEvents, 2).size());
        assertNull("unsubscribed listener must not receive later updates",
                firstEvents.poll(500, TimeUnit.MILLISECONDS));

        registry.unregister(instance("127.0.0.1", 19032, 1.0d));
        assertEquals(1, awaitSize(secondEvents, 1).size());
        registry.unsubscribe(SERVICE_KEY, second);
        registry.register(instance("127.0.0.1", 19033, 1.0d), RegisterOptions.defaultInstance());
        assertNull("closed watch must stop notifying", secondEvents.poll(700, TimeUnit.MILLISECONDS));
    }

    @Test
    public void listReturnsCachedInstancesWhenRegistryIsDown() throws Exception {
        registry.register(instance("127.0.0.1", 19011, 1.0d), RegisterOptions.defaultInstance());
        assertEquals(1, registry.list(SERVICE_KEY).size());

        server.stop();

        List<InstanceInfo> cached = registry.list(SERVICE_KEY);
        assertEquals(1, cached.size());
        assertEquals("127.0.0.1:19011", cached.get(0).address());
    }

    @Test
    public void namespaceIsNormalizedIntoBasePath() throws Exception {
        registry.close();
        RegistryConfig config = new RegistryConfig()
                .setType("zookeeper")
                .setAddress(server.getConnectString())
                .setNamespace("/team-a/")
                .setExtra(timeouts());
        registry = new ZookeeperRegistry(config);
        registry.register(instance("127.0.0.1", 19021, 1.0d), RegisterOptions.defaultInstance());
        assertEquals(1, registry.list(SERVICE_KEY).size());

        CuratorFramework probe = CuratorFrameworkFactory.newClient(server.getConnectString(), new RetryOneTime(200));
        probe.start();
        try {
            String encoded = Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(SERVICE_KEY.getBytes(StandardCharsets.UTF_8));
            assertNotNull("namespace path should be /racerpc/team-a",
                    probe.checkExists().forPath("/racerpc/team-a/" + encoded));
        } finally {
            probe.close();
        }
    }

    private static List<InstanceInfo> awaitSize(BlockingQueue<List<InstanceInfo>> events, int size)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            List<InstanceInfo> event = events.poll(500, TimeUnit.MILLISECONDS);
            if (event != null && event.size() == size) {
                return event;
            }
        }
        throw new AssertionError("expected instance list size " + size);
    }

    private static Map<String, String> extra() {
        Map<String, String> extra = timeouts();
        extra.put("basePath", "/racerpc-test-" + UUID.randomUUID());
        return extra;
    }

    private static Map<String, String> timeouts() {
        Map<String, String> extra = new HashMap<String, String>();
        extra.put("sessionTimeoutMs", "10000");
        extra.put("connectionTimeoutMs", "5000");
        return extra;
    }

    private static InstanceInfo instance(String host, int port, double weight) {
        Map<String, String> metadata = new HashMap<String, String>();
        metadata.put("zone", "test");
        return new InstanceInfo()
                .setServiceKey(SERVICE_KEY)
                .setHost(host)
                .setPort(port)
                .setWeight(weight)
                .setTransportType("native")
                .setMetadata(metadata);
    }

    private static final class QueueNotifyListener implements NotifyListener {

        private final BlockingQueue<List<InstanceInfo>> events;

        private QueueNotifyListener(BlockingQueue<List<InstanceInfo>> events) {
            this.events = events;
        }

        @Override
        public void notify(String serviceKey, List<InstanceInfo> instances) {
            events.add(instances);
        }
    }
}
