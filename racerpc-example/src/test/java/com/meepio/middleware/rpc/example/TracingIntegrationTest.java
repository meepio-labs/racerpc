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
import com.meepio.middleware.rpc.governance.trace.TracingClusterInvoker;
import com.meepio.middleware.rpc.observation.NoopTraceProvider;
import com.meepio.middleware.rpc.observation.SkyWalkingTraceProvider;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * 链路追踪接入测试：traceId 从 Consumer 经 attachments 透传到 Provider。
 * SkyWalking agent 不在场时，TraceProvider 回退到本框架生成的 traceId。
 */
public class TracingIntegrationTest {

    @Test
    public void testTraceIdPropagation() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        final AtomicReference<String> providerTraceId = new AtomicReference<String>();

        RpcServer server = new RpcServer(tf.createServer(18993), sf, mapper);
        NativeResponseWriter writer = new NativeResponseWriter();
        server.setSendBackHook(writer);
        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        server.export(serviceKey, HelloService.class, new HelloService() {
            @Override
            public HelloResp sayHello(HelloReq req) {
                // Provider 端读取透传过来的 traceId
                providerTraceId.set(InvocationContext.current().getTraceId());
                return new HelloResp("hello, " + req.getName());
            }
        });
        server.start(18993);

        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(18993)
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);

        // SkyWalkingTraceProvider：agent 不在场时 toolkitAvailable=false，回退本框架生成 traceId
        SkyWalkingTraceProvider swProvider = new SkyWalkingTraceProvider();
        TracingClusterInvoker tracingInvoker = new TracingClusterInvoker(
                new FailfastClusterInvoker(new RandomLoadBalance()), swProvider);

        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(3000).setCluster("failfast");
        HelloService refer = referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), tracingInvoker);

        HelloService.HelloResp resp = refer.sayHello(new HelloService.HelloReq("trace-test"));
        assertEquals("hello, trace-test", resp.getMessage());

        // traceId 应在 Consumer 端生成、经 attachments 透传到 Provider
        String consumerTraceId = InvocationContext.current().getTraceId();
        assertNotNull("consumer traceId should be set", consumerTraceId);
        assertNotNull("provider should receive traceId", providerTraceId.get());
        assertTrue("traceId should start with trace- prefix, got: " + providerTraceId.get(),
                providerTraceId.get().startsWith("trace-"));
        // SkyWalking toolkit 不在场，toolkitAvailable 应为 false（验证优雅降级）
        assertTrue("SW toolkit should be absent in test env", !swProvider.isToolkitAvailable());
        assertEquals("skywalking", swProvider.type());

        client.close();
        server.getTransportServer().shutdownGracefully();
        InvocationContext.clear();
    }

    @Test
    public void testNoopTraceProviderCompatibility() {
        // NoopTraceProvider 不抛异常、不做事
        NoopTraceProvider noop = new NoopTraceProvider();
        assertEquals("noop", noop.type());
        TracingClusterInvoker invoker = new TracingClusterInvoker(
                new FailfastClusterInvoker(new RandomLoadBalance()), noop);
        assertNotNull(invoker);
    }
}
