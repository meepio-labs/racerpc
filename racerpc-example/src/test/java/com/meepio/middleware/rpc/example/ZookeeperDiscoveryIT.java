package com.meepio.middleware.rpc.example;

import com.meepio.demo.api.EchoProto;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.example.api.EchoService;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import com.meepio.middleware.rpc.spring.RpcReferenced;
import com.meepio.middleware.rpc.spring.RpcService;
import org.junit.Test;
import org.junit.AssumptionViolatedException;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.*;

/**
 * 真实 ZooKeeper 上的端到端验收：Provider 在独立 JVM 注册，Consumer 通过服务发现选址并完成调用，
 * Provider 退出后临时节点被摘除。用 {@code -Pzookeeper-discovery-it} 显式启用。
 */
public class ZookeeperDiscoveryIT {

    public interface Echo {
        String echo(String message);
    }

    @RpcService(interfaceClass = Echo.class, group = "racerpc-zk-it")
    public static class Provider implements Echo {
        public String echo(String message) {
            return System.getProperty("racerpc.it.providerId") + "/" + message;
        }
    }

    public static class Consumer {
        @RpcReferenced(interfaceClass = Echo.class, group = "racerpc-zk-it", timeoutMillis = 5000)
        Echo echo;
    }

    public static class ProtoConsumer {
        @RpcReferenced(interfaceClass = EchoService.class, timeoutMillis = 5000)
        EchoService echo;
    }

    @Test
    public void zookeeperRequiresAnAddress() {
        BeanCreationException failure = assertThrows(BeanCreationException.class,
                () -> context(" ", "/racerpc-it-invalid", Consumer.class));
        assertTrue(failure.getMostSpecificCause().getMessage().contains("rpc.registry.address"));
    }

    @Test
    public void discoversAnotherJvmAndRemovesEphemeralNodeAfterShutdown() throws Exception {
        String address = System.getProperty("racerpc.it.zookeeper.address", "127.0.0.1:2181");
        String basePath = "/racerpc-it-" + UUID.randomUUID().toString().replace("-", "");
        String key = ServiceKeyUtil.build("racerpc-zk-it", Echo.class.getName(), "1.0.0");
        String id = UUID.randomUUID().toString();
        try (AnnotationConfigApplicationContext ctx = context(address, basePath, Consumer.class)) {
            Registry discovery = ctx.getBean(Registry.class);
            assertEquals("ZookeeperRegistry", discovery.getClass().getSimpleName());
            assertTrue("use a fresh basePath with no provider for " + key, discovery.list(key).isEmpty());

            String java = new File(System.getProperty("java.home"), "bin/java").getPath();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            Process provider = new ProcessBuilder(java, "-Dracerpc.it.providerId=" + id, "-cp", classpath,
                    ZookeeperDiscoveryIT.class.getName(), address, basePath)
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.INHERIT).start();
            try {
                await(() -> !provider.isAlive() || !discovery.list(key).isEmpty());
                assertTrue("provider failed to start", provider.isAlive());
                assertEquals(id + "/hello", ctx.getBean(Consumer.class).echo.echo("hello"));
                provider.getOutputStream().close();
                assertTrue("provider did not exit", provider.waitFor(30, TimeUnit.SECONDS));
                assertEquals(0, provider.exitValue());
                await(() -> discovery.list(key).isEmpty());
            } finally {
                provider.getOutputStream().close();
                if (!provider.waitFor(5, TimeUnit.SECONDS)) {
                    provider.destroyForcibly();
                    provider.waitFor(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    /**
     * 跨语言链路：Node Provider 注册到 ZooKeeper，Java Consumer 通过同一路径布局发现并完成 protobuf 调用。
     */
    @Test
    public void javaConsumerDiscoversNodeProviderThroughZookeeper() throws Exception {
        File script = new File(ConformancePaths.nodeConformanceScript());
        File nodeRoot = ConformancePaths.nodeRoot();
        if (!script.exists()
                || !new File(nodeRoot, "node_modules/protobufjs").exists()
                || !new File(nodeRoot, "node_modules/node-zookeeper-client").exists()) {
            throw new AssumptionViolatedException(
                    "node conformance dependencies not installed in " + nodeRoot
                            + ". Setup: cd racerpc-node && npm install");
        }

        String address = System.getProperty("racerpc.it.zookeeper.address", "127.0.0.1:2181");
        String basePath = "/racerpc-it-node-" + UUID.randomUUID().toString().replace("-", "");
        String key = ServiceKeyUtil.build("default", EchoService.class.getName(), "1.0.0");
        TypeRegistry.register("demo.EchoReq", EchoProto.EchoReq.class);
        TypeRegistry.register("demo.EchoResp", EchoProto.EchoResp.class);
        Process node = new ProcessBuilder("node", script.getAbsolutePath(), "-mode=server", "-port=0",
                "-registry=zookeeper", "-zkAddr=" + address, "-basePath=" + basePath)
                .redirectErrorStream(true).start();
        try {
            BufferedReader output = new BufferedReader(new InputStreamReader(node.getInputStream()));
            String ready = ConformanceProcessOutput.awaitReady(output);
            assertNotNull("node provider failed to start", ready);

            try (AnnotationConfigApplicationContext ctx = context(address, basePath, ProtoConsumer.class, "PROTOBUF")) {
                Registry discovery = ctx.getBean(Registry.class);
                await(() -> !discovery.list(key).isEmpty());
                EchoProto.EchoResp response = ctx.getBean(ProtoConsumer.class).echo.echo(
                        EchoProto.EchoReq.newBuilder().setMessage("hello-from-node-zk").build());
                assertEquals("hello-from-node-zk", response.getMessage());
                assertEquals("node-server", response.getFrom());

                node.destroy();
                assertTrue("node provider did not exit", node.waitFor(30, TimeUnit.SECONDS));
                await(() -> discovery.list(key).isEmpty());
            }
        } finally {
            TypeRegistry.clear();
            if (node.isAlive()) {
                node.destroyForcibly();
                node.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    /** 独立 JVM，端口由系统分配；stdin EOF 触发 Spring 上下文关闭与实例注销。 */
    public static void main(String[] args) throws Exception {
        try (AnnotationConfigApplicationContext ctx = context(args[0], args[1], Provider.class)) {
            System.in.read();
        }
    }

    private static AnnotationConfigApplicationContext context(String address, String basePath, Class<?> role) {
        return context(address, basePath, role, "JSON");
    }

    private static AnnotationConfigApplicationContext context(String address, String basePath, Class<?> role,
                                                              String serializeType) {
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        Map<String, Object> properties = new HashMap<>();
        properties.put("rpc.registry.type", "zookeeper");
        properties.put("rpc.registry.address", address);
        properties.put("rpc.registry.extra.basePath", basePath);
        properties.put("rpc.registry.extra.sessionTimeoutMs", "10000");
        properties.put("rpc.transport.port", 0);
        properties.put("rpc.serialize.type", serializeType);
        ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("zookeeperIT", properties));
        ctx.register(RpcAutoConfiguration.class, role);
        ctx.refresh();
        return ctx;
    }

    private static void await(BooleanSupplier ready) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!ready.getAsBoolean()) {
            assertTrue("timed out waiting for ZooKeeper discovery", System.nanoTime() < deadline);
            Thread.sleep(100);
        }
    }
}
