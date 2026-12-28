package com.meepio.middleware.rpc.registry.weaver;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryException;
import com.meepio.middleware.rpc.registry.RegistryFactory;
import com.meepio.middleware.weaver.proto.HealthStatus;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import org.junit.Test;

import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * WeaverRegistry 单元测试：服务键映射、AP/CP 实例转换（metadata/weight/transportType/instanceId）、健康过滤、工厂与 SPI 注册。
 */
public class WeaverRegistryTest {

    /** 服务键映射：RaceRPC group 提升为 Weaver ServiceKey.group，serviceName 只保留 interface:version。 */
    @Test
    public void mapsServiceKeyToWeaverServiceKey() {
        ServiceKey key = WeaverRegistry.toWeaverServiceKey("prod",
                "racerpc-it/com.meepio.middleware.rpc.example.api.EchoService:1.0.0");
        assertEquals("prod", key.getNamespace());
        assertEquals("racerpc-it", key.getGroup());
        assertEquals("racerpc-it", key.getGroup());
        assertEquals("com.meepio.middleware.rpc.example.api.EchoService:1.0.0", key.getServiceName());
        // 缺少 group 段或空 group 属于非法 serviceKey，直接拒绝。
        try {
            WeaverRegistry.toWeaverServiceKey("default", "com.meepio.Echo:1.0.0");
            fail("expected IllegalArgumentException for missing group");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("group/interface:version"));
        }
        try {
            WeaverRegistry.toWeaverServiceKey("default", "/com.meepio.Echo:1.0.0");
            fail("expected IllegalArgumentException for empty group");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("group"));
        }
    }

    /** 注册转换：transportType/weight 写入 metadata 与 protocol，其它 metadata 原样保留。 */
    @Test
    public void mapsInstanceInfoToWeaverRegistration() {
        HashMap<String, String> metadata = new HashMap<String, String>();
        metadata.put("idc", "bj");
        InstanceInfo info = new InstanceInfo()
                .setServiceKey("group/com.meepio.Echo:1.0.0")
                .setHost("127.0.0.1")
                .setPort(18888)
                .setTransportType("grpc")
                .setWeight(2.5d)
                .setMetadata(metadata);
        InstanceRegistration registration = WeaverRegistry.toRegistration("default", "default", info);
        assertEquals("group", registration.getServiceKey().getGroup());
        assertEquals("com.meepio.Echo:1.0.0", registration.getServiceKey().getServiceName());
        assertEquals("default", registration.getCluster());
        assertEquals("127.0.0.1", registration.getHost());
        assertEquals(18888, registration.getPort());
        assertEquals("grpc", registration.getProtocol());
        assertEquals("grpc", registration.getMetadataMap().get(WeaverRegistry.META_TRANSPORT_TYPE));
        assertEquals("2.5", registration.getMetadataMap().get(WeaverRegistry.META_RPC_WEIGHT));
        assertEquals("bj", registration.getMetadataMap().get("idc"));
    }

    /** 消费转换：过滤 disabled 与 UNHEALTHY，还原 transportType/weight/metadata。 */
    @Test
    public void mapsSnapshotInstancesAndFiltersUnavailable() {
        InstanceView healthy = InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(ServiceKey.newBuilder()
                        .setNamespace("default").setGroup("default").setServiceName("svc"))
                        .setHost("10.0.0.1").setPort(8080))
                .setEnabled(true)
                .setHealth(HealthStatus.HEALTHY)
                .setCluster("blue")
                .setProtocol("native")
                .putMetadata(WeaverRegistry.META_TRANSPORT_TYPE, "grpc")
                .putMetadata(WeaverRegistry.META_RPC_WEIGHT, "1.5")
                .putMetadata("idc", "sh")
                .build();
        InstanceView disabled = InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(ServiceKey.newBuilder()
                        .setNamespace("default").setGroup("default").setServiceName("svc"))
                        .setHost("10.0.0.2").setPort(8081))
                .setEnabled(false)
                .setHealth(HealthStatus.HEALTHY)
                .build();
        InstanceView unhealthy = InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(ServiceKey.newBuilder()
                        .setNamespace("default").setGroup("default").setServiceName("svc"))
                        .setHost("10.0.0.3").setPort(8082))
                .setEnabled(true)
                .setHealth(HealthStatus.UNHEALTHY)
                .build();
        List<InstanceInfo> mapped = WeaverRegistry.toInstanceInfos("group/com.meepio.Echo:1.0.0",
                Arrays.asList(healthy, disabled, unhealthy));
        assertEquals(1, mapped.size());
        InstanceInfo info = mapped.get(0);
        assertEquals("group/com.meepio.Echo:1.0.0", info.getServiceKey());
        assertEquals("10.0.0.1", info.getHost());
        assertEquals(8080, info.getPort());
        assertEquals("blue", info.getCluster());
        assertEquals("grpc", info.getTransportType());
        assertEquals(1.5d, info.getWeight(), 0.0001d);
        assertEquals("sh", info.getMetadata().get("idc"));
    }

    /** RaceRPC 默认权重 1.0 与缺少 metadata 权重时回落行为。 */
    @Test
    public void defaultsWeightWhenMetadataMissing() {
        InstanceView view = InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(ServiceKey.newBuilder()
                        .setNamespace("default").setGroup("default").setServiceName("svc"))
                        .setHost("10.0.0.1").setPort(8080))
                .setEnabled(true)
                .setHealth(HealthStatus.HEALTHY)
                .setWeight(0)
                .build();
        List<InstanceInfo> mapped = WeaverRegistry.toInstanceInfos("g/i:1", Collections.singletonList(view));
        assertEquals(1, mapped.size());
        assertEquals(1.0d, mapped.get(0).getWeight(), 0.0001d);
        assertEquals("native", mapped.get(0).getTransportType());
    }

    /** 工厂类型与 META-INF/rpc SPI 注册文件存在。 */
    @Test
    public void factoryTypeAndSpiRegistration() throws Exception {
        RegistryFactory factory = new WeaverRegistryFactory();
        assertEquals("weaver", factory.type());
        InputStream in = getClass().getClassLoader()
                .getResourceAsStream("META-INF/rpc/com.meepio.middleware.rpc.registry.RegistryFactory");
        assertNotNull(in);
        try {
            java.util.Scanner scanner = new java.util.Scanner(in, "UTF-8").useDelimiter("\\A");
            String content = scanner.hasNext() ? scanner.next() : "";
            assertTrue(content.contains("weaver=" + WeaverRegistryFactory.class.getName()));
        } finally {
            in.close();
        }
    }

    /** 地址缺失 fail-fast。 */
    @Test
    public void rejectsMissingAddress() {
        try {
            new WeaverRegistry(new RegistryConfig());
            fail("expected RegistryException");
        } catch (RegistryException expected) {
            assertTrue(expected.getMessage().contains("address"));
        }
    }

    /** CP 持久实例转换：字段映射到 Weaver CP 请求（整数权重近似 + metadata 保留小数权重 + instanceId 生成）。 */
    @Test
    public void mapsInstanceInfoToPersistentRegistration() {
        HashMap<String, String> metadata = new HashMap<String, String>();
        metadata.put("idc", "sh");
        InstanceInfo info = new InstanceInfo()
                .setServiceKey("group/com.meepio.Echo:1.0.0")
                .setHost(" 10.0.0.8 ")
                .setPort(18889)
                .setTransportType("native")
                .setWeight(2.5d)
                .setMetadata(metadata);

        com.meepio.middleware.weaver.sdk.cp.PersistentInstanceRegistration registration =
                WeaverRegistry.toPersistentRegistration("prod", "bj", info);

        assertEquals("prod", registration.serviceKey().getNamespace());
        assertEquals("group", registration.serviceKey().getGroup());
        assertEquals("com.meepio.Echo:1.0.0", registration.serviceKey().getServiceName());
        assertEquals("bj", registration.cluster());
        assertEquals("10.0.0.8", registration.host());
        assertEquals(18889, registration.port());
        assertEquals("10.0.0.8:18889", registration.instanceId());
        assertTrue(registration.enabled());
        assertEquals(3, registration.weight());
        assertEquals("native", registration.protocol());
        assertEquals("native", registration.metadata().get(WeaverRegistry.META_TRANSPORT_TYPE));
        assertEquals("2.5", registration.metadata().get(WeaverRegistry.META_RPC_WEIGHT));
        assertEquals("sh", registration.metadata().get("idc"));
        try {
            registration.metadata().put("x", "y");
            fail("metadata must be immutable");
        } catch (UnsupportedOperationException expected) {
            // 预期：metadata 为不可变副本。
        }
    }

    /** CP 实例标识可由 metadata rpc.instanceId 覆盖，便于跨协议/重启保持稳定标识。 */
    @Test
    public void persistentInstanceIdCanBeOverriddenByMetadata() {
        HashMap<String, String> metadata = new HashMap<String, String>();
        metadata.put(WeaverRegistry.META_INSTANCE_ID, "fixed-instance-id");
        InstanceInfo info = new InstanceInfo()
                .setServiceKey("group/com.meepio.Echo:1.0.0")
                .setHost("10.0.0.8")
                .setPort(18889)
                .setMetadata(metadata);
        com.meepio.middleware.weaver.sdk.cp.PersistentInstanceRegistration registration =
                WeaverRegistry.toPersistentRegistration("default", "default", info);
        assertEquals("fixed-instance-id", registration.instanceId());
    }

    /** RaceRPC 小数权重到 Weaver CP 整数权重：正数四舍五入至少 1，非正/非法回落 0（使用服务策略默认权重）。 */
    @Test
    public void mapsWeightToCpIntegerWeight() {
        assertEquals(0, WeaverRegistry.toCpWeight(0.0d));
        assertEquals(0, WeaverRegistry.toCpWeight(-3.0d));
        assertEquals(0, WeaverRegistry.toCpWeight(Double.NaN));
        assertEquals(0, WeaverRegistry.toCpWeight(Double.POSITIVE_INFINITY));
        assertEquals(1, WeaverRegistry.toCpWeight(0.4d));
        assertEquals(2, WeaverRegistry.toCpWeight(1.5d));
        assertEquals(3, WeaverRegistry.toCpWeight(2.5d));
    }
}
