package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import com.meepio.middleware.rpc.spring.RpcReferenced;
import com.meepio.middleware.rpc.spring.RpcService;
import org.junit.Test;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.io.File;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.*;

/** Run against a dedicated Nacos instance with the nacos-discovery-it Maven profile. */
public class NacosDiscoveryIT {
    public interface Echo {
        String echo(String message);
    }

    @RpcService(interfaceClass = Echo.class, group = "racerpc-it")
    public static class Provider implements Echo {
        public String echo(String message) {
            return System.getProperty("racerpc.it.providerId") + "/" + message;
        }
    }

    public static class Consumer {
        @RpcReferenced(interfaceClass = Echo.class, group = "racerpc-it", timeoutMillis = 5000)
        Echo echo;
    }

    @Test
    public void nacosRequiresAnAddress() {
        BeanCreationException failure = assertThrows(BeanCreationException.class, () -> context(" ", Consumer.class));
        assertTrue(failure.getMostSpecificCause().getMessage().contains("rpc.registry.address"));
    }

    @Test
    public void discoversAnotherJvmAndRemovesItAfterShutdown() throws Exception {
        String address = System.getProperty("racerpc.it.nacos.address", "127.0.0.1:8848");
        String key = ServiceKeyUtil.build("racerpc-it", Echo.class.getName(), "1.0.0");
        String id = UUID.randomUUID().toString();
        try (AnnotationConfigApplicationContext ctx = context(address, Consumer.class)) {
            Registry discovery = ctx.getBean(Registry.class);
            assertEquals("NacosRegistry", discovery.getClass().getSimpleName());
            assertTrue("use a test registry with no provider for " + key, discovery.list(key).isEmpty());
            String java = new File(System.getProperty("java.home"), "bin/java").getPath();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            Process provider = new ProcessBuilder(java, "-Dracerpc.it.providerId=" + id, "-cp", classpath,
                    NacosDiscoveryIT.class.getName(), address).redirectErrorStream(true)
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

    /** Separate JVM, port assigned by the OS. EOF on stdin closes the Spring context. */
    public static void main(String[] args) throws Exception {
        try (AnnotationConfigApplicationContext ctx = context(args[0], Provider.class)) {
            System.in.read();
        }
    }

    private static AnnotationConfigApplicationContext context(String address, Class<?> role) {
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        Map<String, Object> properties = new HashMap<>();
        properties.put("rpc.registry.type", "nacos");
        properties.put("rpc.registry.address", address);
        properties.put("rpc.transport.port", 0);
        properties.put("rpc.serialize.type", "JSON");
        ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("nacosIT", properties));
        ctx.register(RpcAutoConfiguration.class, role);
        ctx.refresh();
        return ctx;
    }

    private static void await(BooleanSupplier ready) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!ready.getAsBoolean()) {
            assertTrue("timed out waiting for Nacos discovery", System.nanoTime() < deadline);
            Thread.sleep(100);
        }
    }
}
