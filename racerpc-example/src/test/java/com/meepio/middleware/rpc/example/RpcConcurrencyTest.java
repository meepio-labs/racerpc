package com.meepio.middleware.rpc.example;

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
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;

/**
 * 并发调用测试：验证同一 RpcClient 并发下不丢响应。
 *
 * 批次二修复：static 共享 EventLoopGroup + send 不重连 + requestId→channel 精确回写
 * + 协议解码 magic 不匹配断连。预期并发下 0 丢失。
 */
public class RpcConcurrencyTest {

    @Test
    public void testConcurrentCalls() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        int port = TestPorts.free();
        RpcServer server = new RpcServer(tf.createServer(port), sf, mapper);
        server.setSendBackHook(new NativeResponseWriter());

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        server.export(serviceKey, HelloService.class, new HelloServiceImpl());
        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(port)
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());
        server.start(port);

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);
        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(5000).setCluster("failfast");
        HelloService refer = referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), new FailfastClusterInvoker(new RandomLoadBalance()));

        // 20 个工作线程，每个线程顺序调用 20 次。
        int threads = 20;
        int perThread = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger err = new AtomicInteger();
        final String[] firstErr = new String[1];
        List<Future<?>> futures = new ArrayList<Future<?>>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(new Runnable() {
                @Override
                public void run() {
                    for (int j = 0; j < perThread; j++) {
                        try {
                            String name = "c-" + UUID.randomUUID();
                            HelloService.HelloResp resp = refer.sayHello(new HelloService.HelloReq(name));
                            if (resp.getMessage().startsWith("hello, " + name)) {
                                ok.incrementAndGet();
                            } else {
                                err.incrementAndGet();
                            }
                        } catch (Exception e) {
                            err.incrementAndGet();
                            synchronized (firstErr) {
                                if (firstErr[0] == null) {
                                    firstErr[0] = e.getClass().getSimpleName() + ": " + e.getMessage();
                                }
                            }
                        }
                    }
                }
            }));
        }
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        int total = threads * perThread;
        String diag = "[CONCURRENCY] total=" + total + " ok=" + ok.get() + " err=" + err.get()
                + " firstErr=" + firstErr[0]
                + "\n  client: requestsSent=" + client.getRequestsSent()
                + " sendFailed=" + client.getSendFailed()
                + " responsesReceived=" + client.getResponsesReceived()
                + " responsesNoPending=" + client.getResponsesNoPending()
                + "\n  server: requestsReceived=" + server.getRequestsReceived()
                + " responsesSent=" + server.getResponsesSent()
                + " responsesSendFailed=" + server.getResponsesSendFailed();
        System.err.println(diag);
        try {
            java.io.PrintWriter pw = new java.io.PrintWriter("rpc_concurrency_diag.txt");
            pw.println(diag);
            pw.close();
        } catch (Exception ignored) {}

        assertEquals(diag, total, ok.get());
        assertEquals(total, ok.get() + err.get());

        client.close();
        server.getTransportServer().shutdownGracefully();
    }

    @Test
    public void concurrentClientsReceiveTheirOwnReplies() throws Exception {
        NativeTransportFactory tf = new NativeTransportFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        SerializerFactory sf = new SerializerFactory();
        StaticRegistry registry = new StaticRegistry();
        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        RpcServer server = new RpcServer(tf.createServer(0), sf, mapper);
        server.export(serviceKey, HelloService.class, new HelloServiceImpl());
        server.setSendBackHook(new NativeResponseWriter());
        server.start(0);

        List<RpcClient> clients = new ArrayList<>();
        List<Future<?>> workers = new ArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            registry.register(new InstanceInfo().setServiceKey(serviceKey).setHost("127.0.0.1")
                    .setPort(server.getTransportServer().boundPort()), RegisterOptions.defaultInstance());
            for (int i = 0; i < 8; ++i) {
                RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
                clients.add(client);
                ReferFactory factory = new ReferFactory(new RegistryDiscovery(registry), client);
                RandomLoadBalance balance = new RandomLoadBalance();
                HelloService proxy = factory.create(HelloService.class, serviceKey,
                        InvocationOptions.defaults().setTimeoutMillis(3000), balance,
                        new FailfastClusterInvoker(balance));
                final int clientNumber = i;
                workers.add(pool.submit(() -> {
                    for (int call = 0; call < 50; ++call) {
                        String marker = clientNumber + "/" + call;
                        assertEquals("hello, " + marker + " (from racerpc-provider)",
                                proxy.sayHello(new HelloService.HelloReq(marker)).getMessage());
                    }
                }));
            }
            for (Future<?> worker : workers) worker.get(30, TimeUnit.SECONDS);
            assertEquals(400, server.getResponsesSent());
        } finally {
            pool.shutdownNow();
            for (RpcClient client : clients) client.close();
            server.getTransportServer().shutdownGracefully();
        }
    }

    static class HelloServiceImpl implements HelloService {
        @Override
        public HelloResp sayHello(HelloReq req) {
            return new HelloResp("hello, " + req.getName() + " (from racerpc-provider)");
        }
    }
}
