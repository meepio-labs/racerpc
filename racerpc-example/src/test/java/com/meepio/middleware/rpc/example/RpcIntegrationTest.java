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

import static org.junit.Assert.assertEquals;

/**
 * 集成测试：同 JVM 启动 Server + Client + StaticRegistry，验证自研协议栈 unary 调用闭环。
 */
public class RpcIntegrationTest {

    @Test
    public void testUnaryCall() throws Exception {
        // 1. 装配
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        int port = TestPorts.free();
        RpcServer server = new RpcServer(tf.createServer(port), sf, mapper);
        server.setSendBackHook(new NativeResponseWriter());

        String serviceKey = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        server.export(serviceKey, HelloService.class, new HelloServiceImpl());

        // 2. 注册实例 + 启动服务端
        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey)
                .setHost("127.0.0.1")
                .setPort(port)
                .setTransportType("native")
                .setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());
        server.start(port);

        // 3. 构造 Consumer
        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RegistryDiscovery discovery = new RegistryDiscovery(registry);
        ReferFactory referFactory = new ReferFactory(discovery, client);

        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(3000)
                .setCluster("failfast");
        HelloService refer = referFactory.create(HelloService.class, serviceKey, options,
                new RandomLoadBalance(), new FailfastClusterInvoker(new RandomLoadBalance()));

        // 4. 发起调用
        HelloService.HelloResp resp = refer.sayHello(new HelloService.HelloReq("integration-test"));

        // 5. 断言
        assertEquals("hello, integration-test (from racerpc-provider)", resp.getMessage());

        // 6. 清理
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
