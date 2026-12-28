package com.meepio.middleware.rpc.registry.weaver;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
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
 * WeaverRegistry 单元测试：服务键映射、实例转换（metadata/weight/transportType）、健康过滤、工厂与 SPI 注册、CP 拒绝。
 */
public class WeaverRegistryTest {

    /** 服务键映射：RaceRPC 的 group/interface:version 转成无路径分隔符的 Weaver serviceName。 */
    @Test
    public void mapsServiceKeyToWeaverServiceKey() {
        ServiceKey key = WeaverRegistry.toWeaverServiceKey("prod", "bj",
                "racerpc-it/com.meepio.middleware.rpc.example.api.EchoService:1.0.0");
        assertEquals("prod", key.getNamespace());
        assertEquals("bj", key.getCluster());
        assertEquals("racerpc-it.com.meepio.middleware.rpc.example.api.EchoService:1.0.0", key.getServiceName());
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
        assertEquals("group.com.meepio.Echo:1.0.0", registration.getServiceKey().getServiceName());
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
                        .setNamespace("default").setServiceName("svc").setCluster("default"))
                        .setHost("10.0.0.1").setPort(8080))
                .setEnabled(true)
                .setHealth(HealthStatus.HEALTHY)
                .setProtocol("native")
                .putMetadata(WeaverRegistry.META_TRANSPORT_TYPE, "grpc")
                .putMetadata(WeaverRegistry.META_RPC_WEIGHT, "1.5")
                .putMetadata("idc", "sh")
                .build();
        InstanceView disabled = InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(ServiceKey.newBuilder()
                        .setNamespace("default").setServiceName("svc").setCluster("default"))
                        .setHost("10.0.0.2").setPort(8081))
                .setEnabled(false)
                .setHealth(HealthStatus.HEALTHY)
                .build();
        InstanceView unhealthy = InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(ServiceKey.newBuilder()
                        .setNamespace("default").setServiceName("svc").setCluster("default"))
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
        assertEquals("grpc", info.getTransportType());
        assertEquals(1.5d, info.getWeight(), 0.0001d);
        assertEquals("sh", info.getMetadata().get("idc"));
    }

    /** RaceRPC 默认权重 1.0 与缺少 metadata 权重时回落行为。 */
    @Test
    public void defaultsWeightWhenMetadataMissing() {
        InstanceView view = InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(ServiceKey.newBuilder()
                        .setNamespace("default").setServiceName("svc").setCluster("default"))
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

    /** CP/非临时实例明确拒绝（当前适配器仅支持 AP 临时实例）。 */
    @Test
    public void rejectsCpPersistentRegistration() {
        RegistryConfig config = new RegistryConfig().setType("weaver").setAddress("127.0.0.1:1");
        WeaverRegistry registry = new WeaverRegistry(config);
        try {
            InstanceInfo info = new InstanceInfo().setServiceKey("g/i:1").setHost("127.0.0.1").setPort(8080);
            RegisterOptions cp = new RegisterOptions()
                    .setConsistencyLevel(ConsistencyLevel.CP)
                    .setEphemeral(false);
            registry.register(info, cp);
            fail("expected RegistryException");
        } catch (RegistryException expected) {
            assertTrue(expected.getMessage().contains("AP ephemeral"));
        } finally {
            registry.close();
        }
    }
}
