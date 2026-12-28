package com.meepio.middleware.rpc.registry.weaver;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.NotifyListener;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.SubscribeOptions;
import org.junit.Assume;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 对真实 Weaver Server 的集成测试：通过系统属性 {@code weaver.it.endpoint} 或环境变量
 * {@code WEAVER_IT_ENDPOINT} 指定 gRPC 地址；未设置时自动跳过。
 */
public class WeaverRegistryIntegrationTest {

    @Test
    public void registerSubscribeListAndUnregister() throws Exception {
        String endpoint = System.getProperty("weaver.it.endpoint", System.getenv("WEAVER_IT_ENDPOINT"));
        Assume.assumeTrue("weaver.it.endpoint not configured", endpoint != null && !endpoint.trim().isEmpty());
        String serviceKey = "racerpc-it/com.meepio.middleware.rpc.example.api.EchoService:1.0.0";
        HashMap<String, String> extra = new HashMap<String, String>();
        extra.put("cluster", "default");
        RegistryConfig config = new RegistryConfig()
                .setType("weaver")
                .setAddress(endpoint.trim())
                .setNamespace("default")
                .setExtra(extra);
        WeaverRegistry registry = new WeaverRegistry(config);
        try {
            HashMap<String, String> metadata = new HashMap<String, String>();
            metadata.put("idc", "bj");
            InstanceInfo info = new InstanceInfo()
                    .setServiceKey(serviceKey)
                    .setHost("10.20.30.40")
                    .setPort(18888)
                    .setTransportType("native")
                    .setWeight(1.5d)
                    .setMetadata(metadata);
            registry.register(info, RegisterOptions.defaultInstance());

            List<InstanceInfo> listed = waitFor(registry, serviceKey, 1, 5000L);
            assertInstance(listed.get(0), serviceKey, "native", 1.5d);

            final CountDownLatch gotInitial = new CountDownLatch(1);
            final AtomicReference<List<InstanceInfo>> snapshot = new AtomicReference<List<InstanceInfo>>();
            NotifyListener listener = (key, instances) -> {
                snapshot.set(instances);
                gotInitial.countDown();
            };
            registry.subscribe(serviceKey, SubscribeOptions.defaultInstance(), listener);
            assertTrue("subscribe first snapshot timeout", gotInitial.await(5, TimeUnit.SECONDS));
            assertFalse(snapshot.get().isEmpty());

            registry.unregister(info);
            // list 语义与其它注册中心适配器一致：每次直查最新快照，注销后应立即看不到实例。
            waitFor(registry, serviceKey, 0, 5000L);
            final CountDownLatch removed = new CountDownLatch(1);
            // 重新订阅新的监听器，等待推送/拉取最终看到实例被摘除。
            registry.unsubscribe(serviceKey, listener);
            NotifyListener removalListener = (key, instances) -> {
                if (instances == null || instances.isEmpty()) {
                    removed.countDown();
                }
            };
            registry.subscribe(serviceKey, SubscribeOptions.defaultInstance(), removalListener);
            assertTrue("unregister removal push timeout", removed.await(5, TimeUnit.SECONDS));
        } finally {
            registry.close();
        }
    }

    /**
     * CP 持久实例端到端：注册（CP/ephemeral=false）-> list 可见 -> 注销 -> list 归零。
     *
     * <p>需设置环境变量 {@code WEAVER_IT_CP=true}（或系统属性 {@code weaver.it.cp=true}）且目标
     * Weaver Server 已启用 CP 控制面；未开启时自动跳过。</p>
     */
    @Test
    public void cpRegisterListAndUnregister() throws Exception {
        String endpoint = System.getProperty("weaver.it.endpoint", System.getenv("WEAVER_IT_ENDPOINT"));
        Assume.assumeTrue("weaver.it.endpoint not configured", endpoint != null && !endpoint.trim().isEmpty());
        boolean cpEnabled = Boolean.parseBoolean(System.getProperty("weaver.it.cp", System.getenv("WEAVER_IT_CP")));
        Assume.assumeTrue("weaver.it.cp not enabled", cpEnabled);
        String serviceKey = "racerpc-cp-it/com.meepio.middleware.rpc.example.api.CpEchoService:1.0.0";
        HashMap<String, String> extra = new HashMap<String, String>();
        extra.put("cluster", "default");
        RegistryConfig config = new RegistryConfig()
                .setType("weaver")
                .setAddress(endpoint.trim())
                .setNamespace("default")
                .setExtra(extra);
        WeaverRegistry registry = new WeaverRegistry(config);
        boolean registered = false;
        InstanceInfo info = new InstanceInfo()
                .setServiceKey(serviceKey)
                .setHost("10.20.30.40")
                .setPort(18888)
                .setTransportType("native")
                .setWeight(2.5d)
                .setMetadata(Collections.singletonMap("idc", "bj"));
        try {
            RegisterOptions cp = new RegisterOptions()
                    .setConsistencyLevel(ConsistencyLevel.CP)
                    .setEphemeral(false);
            registry.register(info, cp);
            registered = true;

            List<InstanceInfo> listed = waitFor(registry, serviceKey, 1, 5000L);
            assertInstance(listed.get(0), serviceKey, "native", 2.5d);
            assertEquals("bj", listed.get(0).getMetadata().get("idc"));

            registry.unregister(info);
            registered = false;
            waitFor(registry, serviceKey, 0, 5000L);
        } finally {
            if (registered) {
                // 失败时尽力删除 CP 持久实例，避免污染下一次运行。
                try {
                    registry.unregister(info);
                } catch (RuntimeException ignored) {
                    // 清理失败不影响原始断言异常。
                }
            }
            registry.close();
        }
    }

    private static List<InstanceInfo> waitFor(WeaverRegistry registry, String serviceKey, int expected, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        List<InstanceInfo> current = registry.list(serviceKey);
        while (current.size() != expected && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            current = registry.list(serviceKey);
        }
        assertEquals("unexpected instance count for " + serviceKey + ": " + current, expected, current.size());
        return current;
    }

    private static void assertInstance(InstanceInfo info, String serviceKey, String transport, double weight) {
        assertEquals(serviceKey, info.getServiceKey());
        assertEquals("10.20.30.40", info.getHost());
        assertEquals(18888, info.getPort());
        assertEquals(transport, info.getTransportType());
        assertEquals(weight, info.getWeight(), 0.0001d);
        assertEquals("bj", info.getMetadata().get("idc"));
    }
}
