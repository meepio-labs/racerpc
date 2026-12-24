package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcErrorCode;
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
import com.meepio.middleware.rpc.governance.CircuitBreaker;
import com.meepio.middleware.rpc.governance.RateLimiter;
import com.meepio.middleware.rpc.governance.SlidingWindowCircuitBreaker;
import com.meepio.middleware.rpc.governance.TokenBucketRateLimiter;
import com.meepio.middleware.rpc.governance.consumer.CircuitBreakerInvoker;
import com.meepio.middleware.rpc.governance.provider.RateLimitFilter;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 治理接入调用链路测试：限流（Provider 端）+ 熔断（Consumer 端）。
 */
public class GovernanceIntegrationTest {

    /** Provider 端限流：令牌桶容量 2，第 3 个请求应被拒 */
    @Test
    public void testProviderRateLimit() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        int port = TestPorts.free();
        RpcServer server = new RpcServer(tf.createServer(port), sf, mapper);
        NativeResponseWriter writer = new NativeResponseWriter();
        server.setSendBackHook(writer);

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        server.export(serviceKey, HelloService.class, new HelloServiceImpl());

        // 限流：容量 2，速率 0（不补充），第 3 个请求被拒
        RateLimiter limiter = new TokenBucketRateLimiter(2, 0);
        RateLimitFilter filter = new RateLimitFilter(limiter, server.getFrameProcessor(), sf,
                f -> { writer.accept(f); return null; });
        server.start(port, filter);

        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(port)
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);

        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(3000).setCluster("failfast");
        HelloService refer = referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), new FailfastClusterInvoker(new RandomLoadBalance()));

        // 前 2 个放行
        assertEquals("hello, rl-0 (from racerpc-provider)", refer.sayHello(new HelloService.HelloReq("rl-0")).getMessage());
        assertEquals("hello, rl-1 (from racerpc-provider)", refer.sayHello(new HelloService.HelloReq("rl-1")).getMessage());

        // 第 3 个应被限流
        try {
            refer.sayHello(new HelloService.HelloReq("rl-2"));
            fail("expected rate limit exception");
        } catch (RpcException e) {
            assertEquals(com.meepio.middleware.rpc.RpcErrorCode.LIMIT, e.getCode());
            assertTrue("expected error, got: " + e.getMessage(), e.getMessage() != null);
        }

        client.close();
        server.getTransportServer().shutdownGracefully();
    }

    /** Consumer 端熔断：连续失败触发熔断，后续请求短路 */
    @Test
    public void testConsumerCircuitBreaker() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        // 起一个总是抛错的 provider
        int port = TestPorts.free();
        RpcServer server = new RpcServer(tf.createServer(port), sf, mapper);
        NativeResponseWriter writer = new NativeResponseWriter();
        server.setSendBackHook(writer);
        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        server.export(serviceKey, HelloService.class, new FailingHelloServiceImpl());
        server.start(port);

        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(port)
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);

        // 熔断器：错误率阈值 0.5，窗口 1s，冷却 1s，最少 2 个请求才计算
        CircuitBreaker cb = new SlidingWindowCircuitBreaker(0.5, 1000, 1000, 2);
        CircuitBreakerInvoker cbInvoker = new CircuitBreakerInvoker(
                new FailfastClusterInvoker(new RandomLoadBalance()), cb);

        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(2000).setCluster("failfast");
        HelloService refer = referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), cbInvoker);

        AtomicInteger errors = new AtomicInteger();
        for (int i = 0; i < 5; i++) {
            try {
                refer.sayHello(new HelloService.HelloReq("cb-" + i));
            } catch (Exception e) {
                errors.incrementAndGet();
            }
        }
        // 前 2 次失败累计触发熔断，后续应被熔断短路（5 次全错）
        assertEquals(5, errors.get());
        // 熔断器已 OPEN：再调用应立即短路（不等超时）
        long t0 = System.currentTimeMillis();
        try {
            refer.sayHello(new HelloService.HelloReq("cb-after"));
        } catch (Exception ignored) {}
        long elapsed = System.currentTimeMillis() - t0;
        assertTrue("circuit open should short-circuit fast, elapsed=" + elapsed, elapsed < 500);

        client.close();
        server.getTransportServer().shutdownGracefully();
    }

    static class HelloServiceImpl implements HelloService {
        @Override
        public HelloResp sayHello(HelloReq req) {
            return new HelloResp("hello, " + req.getName() + " (from racerpc-provider)");
        }
    }

    static class FailingHelloServiceImpl implements HelloService {
        @Override
        public HelloResp sayHello(HelloReq req) {
            throw new RuntimeException("provider failure for " + req.getName());
        }
    }
}
