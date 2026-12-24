package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.cluster.FailfastClusterInvoker;
import com.meepio.middleware.rpc.cluster.InvocationOptions;
import com.meepio.middleware.rpc.cluster.RandomLoadBalance;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.LifecycleManager;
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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 优雅上下线测试：
 * 1) 摘流后新请求被拒（draining 状态），Consumer 收到错误；
 * 2) 摘流前已发出的慢请求能正常完成（inFlight 归零后再关闭）。
 */
public class GracefulShutdownTest {

    @Test
    public void testGracefulOffline() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        int port = TestPorts.free();
        RpcServer server = new RpcServer(tf.createServer(port), sf, mapper);
        NativeResponseWriter writer = new NativeResponseWriter();
        server.setSendBackHook(writer);

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        final CountDownLatch slowStart = new CountDownLatch(1);
        final CountDownLatch slowDone = new CountDownLatch(1);
        server.export(serviceKey, HelloService.class, new HelloService() {
            @Override
            public HelloResp sayHello(HelloReq req) {
                if ("slow".equals(req.getName())) {
                    slowStart.countDown();
                    try { Thread.sleep(500); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
                    slowDone.countDown();
                    return new HelloResp("slow-done");
                }
                return new HelloResp("hello, " + req.getName());
            }
        });

        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(port)
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());

        LifecycleManager lifecycle = new LifecycleManager(server, registry, instance, 3000);
        lifecycle.online(port);

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);
        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(3000).setCluster("failfast");
        HelloService refer = referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), new FailfastClusterInvoker(new RandomLoadBalance()));

        // 发起慢请求（在途）
        final AtomicInteger slowResult = new AtomicInteger(-1);
        Thread slowCaller = new Thread(() -> {
            try {
                HelloService.HelloResp r = refer.sayHello(new HelloService.HelloReq("slow"));
                slowResult.set(r.getMessage().equals("slow-done") ? 1 : 0);
            } catch (Exception e) {
                slowResult.set(-2);
            }
        });
        slowCaller.start();
        assertTrue("slow request should start", slowStart.await(2, TimeUnit.SECONDS));

        // 等确认慢请求在途后摘流
        Thread.sleep(50);
        // 发起一个正常请求确认摘流前可调用
        assertEquals("hello, pre", refer.sayHello(new HelloService.HelloReq("pre")).getMessage());

        // 摘流（offline 会 markDraining → unregister → 等 inFlight → shutdown）
        // 在另一线程执行 offline，避免阻塞主线程断言
        final CountDownLatch offlineDone = new CountDownLatch(1);
        Thread offlineThread = new Thread(() -> {
            lifecycle.offline();
            offlineDone.countDown();
        });
        offlineThread.start();

        // 摘流后新请求应被拒
        // 给一点时间让 markDraining 生效（offline 线程先执行 markDraining）
        Thread.sleep(100);
        boolean rejected = false;
        try {
            refer.sayHello(new HelloService.HelloReq("after-drain"));
        } catch (RpcException e) {
            rejected = true;
        } catch (Exception e) {
            rejected = true;
        }
        assertTrue("request after drain should be rejected", rejected);

        // 慢请求应正常完成（offline 等在途归零后才关传输）
        assertTrue("offline should complete", offlineDone.await(5, TimeUnit.SECONDS));
        slowCaller.join(3000);
        assertEquals("slow request should finish during drain", 1, slowResult.get());

        client.close();
    }
}
