package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.cluster.FailfastClusterInvoker;
import com.meepio.middleware.rpc.cluster.InvocationOptions;
import com.meepio.middleware.rpc.cluster.RandomLoadBalance;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.ReferFactory;
import com.meepio.middleware.rpc.core.RegistryDiscovery;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.example.api.HelloService;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 批次 6⑨：Java 背压 inflight 上限 + handler 超时对齐 Go/Python（批次 6⑧）。
 * 验证：默认 inflight 上限 1024、溢出回 LIMIT、handler 超时回 TIMEOUT、
 * 超时后 inflight 在 handler 真正结束时才释放（孤儿线程对背压可见）。
 */
public class JavaBackpressureTimeoutTest {

    private static final int BASE_PORT = 19110;

    /** 默认 inflight 上限 1024：不设 setMaxInflight 时也有上限。 */
    @Test
    public void testDefaultInflightCap() {
        RpcServer server = newServer(BASE_PORT);
        try {
            assertEquals(1024, server.getMaxInflight());
        } finally {
            server.getTransportServer().shutdownGracefully();
        }
    }

    /** inflight 上限触发背压：cap=2，发 5 个慢请求，至少 2 个收 LIMIT。 */
    @Test
    public void testInflightLimit() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        RpcServer server = new RpcServer(tf.createServer(BASE_PORT + 1), sf, mapper);
        NativeResponseWriter writer = new NativeResponseWriter();
        server.setSendBackHook(writer);
        server.setMaxInflight(2);

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        final CountDownLatch gate = new CountDownLatch(1);
        server.export(serviceKey, HelloService.class, new HelloService() {
            public HelloResp sayHello(HelloReq req) {
                try { gate.await(5, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                return new HelloResp("ok");
            }
        });
        startServer(server, registry, serviceKey, BASE_PORT + 1);

        HelloService refer = buildRefer(registry, tf, sf, mapper, serviceKey, 5000);

        final int N = 5;
        final AtomicInteger limitCnt = new AtomicInteger();
        final AtomicInteger okCnt = new AtomicInteger();
        final CountDownLatch done = new CountDownLatch(N);
        for (int i = 0; i < N; i++) {
            new Thread(() -> {
                try {
                    refer.sayHello(new HelloService.HelloReq("x"));
                    okCnt.incrementAndGet();
                } catch (RpcException e) {
                    if (e.getMessage() != null && e.getMessage().contains("server busy")) {
                        limitCnt.incrementAndGet();
                    }
                } catch (Exception ignored) {
                } finally {
                    done.countDown();
                }
            }).start();
        }
        // 等足够时间让 5 个请求都派发到 server
        Thread.sleep(400);
        gate.countDown();
        done.await(10, TimeUnit.SECONDS);

        assertTrue("limitCnt=" + limitCnt.get() + " want >=2", limitCnt.get() >= 2);
        assertTrue("okCnt=" + okCnt.get() + " want <=2", okCnt.get() <= 2);

        cleanup(server);
    }

    /** handler 超时：handler sleep 2s，handlerTimeout=200ms，client ~200ms 收 TIMEOUT。 */
    @Test
    public void testHandlerTimeout() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        RpcServer server = new RpcServer(tf.createServer(BASE_PORT + 2), sf, mapper);
        NativeResponseWriter writer = new NativeResponseWriter();
        server.setSendBackHook(writer);
        server.setMaxInflight(16);
        server.setHandlerTimeout(200);

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        server.export(serviceKey, HelloService.class, new HelloService() {
            public HelloResp sayHello(HelloReq req) {
                try { Thread.sleep(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                return new HelloResp("should-not-reach");
            }
        });
        startServer(server, registry, serviceKey, BASE_PORT + 2);

        HelloService refer = buildRefer(registry, tf, sf, mapper, serviceKey, 5000);

        long start = System.currentTimeMillis();
        try {
            refer.sayHello(new HelloService.HelloReq("t"));
            fail("expected timeout exception");
        } catch (RpcException e) {
            long elapsed = System.currentTimeMillis() - start;
            assertTrue("expected timeout message, got: " + e.getMessage(),
                    e.getMessage() != null && e.getMessage().toLowerCase().contains("timeout"));
            assertTrue("timeout not fast: elapsed=" + elapsed, elapsed < 1500);
        }
        cleanup(server);
    }

    /** 超时后 inflight 仍占用直到 handler 真正结束（批次 6⑧ 核验要点对齐）：
     * 超时响应回写后 inflight >0（孤儿线程可见），handler 跑完后归零。 */
    @Test
    public void testInflightHeldUntilHandlerDone() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        RpcServer server = new RpcServer(tf.createServer(BASE_PORT + 3), sf, mapper);
        NativeResponseWriter writer = new NativeResponseWriter();
        server.setSendBackHook(writer);
        server.setMaxInflight(16);
        server.setHandlerTimeout(150);

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        final CountDownLatch handlerDone = new CountDownLatch(1);
        server.export(serviceKey, HelloService.class, new HelloService() {
            public HelloResp sayHello(HelloReq req) {
                // 模拟不响应中断的慢 handler（如阻塞 IO）：超时 cancel(true) 无法终止它，
                // inflight 仍占用直到 handler 真正结束。验证孤儿线程对背压可见。
                long end = System.currentTimeMillis() + 800;
                while (System.currentTimeMillis() < end) {
                    try { Thread.sleep(50); } catch (InterruptedException e) { /* 忽略中断，继续跑 */ }
                }
                handlerDone.countDown();
                return new HelloResp("late");
            }
        });
        startServer(server, registry, serviceKey, BASE_PORT + 3);

        HelloService refer = buildRefer(registry, tf, sf, mapper, serviceKey, 5000);

        // 触发超时（后台线程，不等结果）
        new Thread(() -> {
            try { refer.sayHello(new HelloService.HelloReq("x")); } catch (Exception ignored) {}
        }).start();
        // 等超时响应已回写（>150ms），handler 还在跑（800ms 未到）
        Thread.sleep(300);
        assertTrue("inflight=0 after timeout response, want >0 (orphan must be visible)",
                server.getInFlight() > 0);
        // 等 handler 真正结束
        assertTrue("handler did not finish", handlerDone.await(2, TimeUnit.SECONDS));
        // handler 结束后 inflight 归零
        long deadline = System.currentTimeMillis() + 1000;
        while (System.currentTimeMillis() < deadline && server.getInFlight() > 0) {
            Thread.sleep(10);
        }
        assertEquals(0, server.getInFlight());

        cleanup(server);
    }

    // ---- helpers ----

    private RpcServer newServer(int port) {
        NativeTransportFactory tf = new NativeTransportFactory();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        return new RpcServer(tf.createServer(port), sf, mapper);
    }

    private void startServer(RpcServer server, StaticRegistry registry, String serviceKey, int port) {
        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(port)
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());
        server.start(port);
    }

    private HelloService buildRefer(StaticRegistry registry, NativeTransportFactory tf,
                                    SerializerFactory sf, DefaultContextMapper mapper,
                                    String serviceKey, int timeoutMs) {
        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);
        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(timeoutMs).setCluster("failfast");
        return referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), new FailfastClusterInvoker(new RandomLoadBalance()));
    }

    private void cleanup(RpcServer server) {
        server.getTransportServer().shutdownGracefully();
    }
}
