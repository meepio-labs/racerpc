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
import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.grpc.GrpcChannelRegistry;
import com.meepio.middleware.rpc.transport.grpc.GrpcContextMapper;
import com.meepio.middleware.rpc.transport.grpc.GrpcTransportFactory;
import com.meepio.middleware.rpc.transport.grpc.GrpcTransportServer;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * 双栈 conformance 测试：
 * 1) InvocationContext 经 DefaultContextMapper（自研 attachments）与 GrpcContextMapper（gRPC metadata）
 *    双向映射后语义等价。
 * 2) 同一份业务实现，分别挂在自研栈与 gRPC 栈上，Consumer 调用结果一致。
 */
public class GrpcConformanceTest {

    /** 双栈 ContextMapper 语义等价 */
    @Test
    public void testContextMapperEquivalence() {
        InvocationContext ctx = new InvocationContext()
                .setTraceId("t-001")
                .setSpanId("s-001")
                .setGrayTag("gray")
                .setTenantId("tenant-7")
                .setAuthToken("token-xyz")
                .setServiceKey("default/HelloService:1.0.0")
                .setMethodName("sayHello")
                .setConsistencyLevel(ConsistencyLevel.CP)
                .setTimeoutMillis(2500L)
                .putExt("k1", "v1");

        // 自研栈：attachments
        DefaultContextMapper dm = new DefaultContextMapper();
        Map<String, String> attachments = dm.toAttachments(ctx);
        InvocationContext back1 = dm.fromAttachments(attachments);

        // gRPC 栈：metadata
        GrpcContextMapper gm = new GrpcContextMapper();
        Map<String, String> metadata = gm.toMetadata(ctx);
        InvocationContext back2 = gm.fromMetadata(metadata);

        // 关键治理字段双栈一致
        assertEquals(ctx.getTraceId(), back1.getTraceId());
        assertEquals(ctx.getTraceId(), back2.getTraceId());
        assertEquals(ctx.getSpanId(), back1.getSpanId());
        assertEquals(ctx.getSpanId(), back2.getSpanId());
        assertEquals(ctx.getGrayTag(), back1.getGrayTag());
        assertEquals(ctx.getGrayTag(), back2.getGrayTag());
        assertEquals(ctx.getTenantId(), back1.getTenantId());
        assertEquals(ctx.getTenantId(), back2.getTenantId());
        assertEquals(ctx.getAuthToken(), back1.getAuthToken());
        assertEquals(ctx.getAuthToken(), back2.getAuthToken());
        assertEquals(ctx.getServiceKey(), back1.getServiceKey());
        assertEquals(ctx.getServiceKey(), back2.getServiceKey());
        assertEquals(ctx.getMethodName(), back1.getMethodName());
        assertEquals(ctx.getMethodName(), back2.getMethodName());
        assertEquals(ctx.getConsistencyLevel(), back1.getConsistencyLevel());
        assertEquals(ctx.getConsistencyLevel(), back2.getConsistencyLevel());
        assertEquals(ctx.getTimeoutMillis(), back1.getTimeoutMillis());
        assertEquals(ctx.getTimeoutMillis(), back2.getTimeoutMillis());
    }

    /** gRPC 栈 unary 调用闭环 */
    @Test
    public void testGrpcUnaryCall() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        GrpcTransportFactory tf = new GrpcTransportFactory();

        GrpcTransportServer transportServer = new GrpcTransportServer();
        RpcServer server = new RpcServer(transportServer, sf, mapper);
        GrpcChannelRegistry grpcRegistry = transportServer.getRegistry();
        server.setSendBackHook(grpcRegistry);

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        server.export(serviceKey, HelloService.class, new HelloServiceImpl());

        server.start(0); // 端口由 grpc 自选
        int port = transportServer.boundPort();
        assertTrue("grpc server should bind a port", port > 0);

        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey)
                .setHost("127.0.0.1")
                .setPort(port)
                .setTransportType("grpc")
                .setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);

        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(5000)
                .setCluster("failfast");
        HelloService refer = referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), new FailfastClusterInvoker(new RandomLoadBalance()));

        HelloService.HelloResp resp = refer.sayHello(new HelloService.HelloReq("grpc-conformance"));
        assertNotNull(resp);
        assertEquals("hello, grpc-conformance (from racerpc-provider)", resp.getMessage());

        client.close();
        server.getTransportServer().shutdownGracefully();
    }

    static class HelloServiceImpl implements HelloService {
        @Override
        public HelloResp sayHello(HelloReq req) {
            return new HelloResp("hello, " + req.getName() + " (from racerpc-provider)");
        }
    }
}
