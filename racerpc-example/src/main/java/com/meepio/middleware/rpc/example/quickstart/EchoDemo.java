package com.meepio.middleware.rpc.example.quickstart;

import com.meepio.demo.api.EchoProto.EchoReq;
import com.meepio.demo.api.EchoProto.EchoResp;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.example.api.EchoService;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import com.meepio.middleware.rpc.spring.RpcService;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.util.concurrent.TimeUnit;

/** Shared Echo endpoint for the four SDK examples in the web guide. */
public final class EchoDemo {
    @RpcService(interfaceClass = EchoService.class)
    public static class Provider implements EchoService {
        public Provider() {
            TypeRegistry.register("demo.EchoReq", EchoReq.class);
            TypeRegistry.register("demo.EchoResp", EchoResp.class);
        }
        @Override
        public EchoResp echo(EchoReq request) {
            return EchoResp.newBuilder().setMessage(request.getMessage()).setFrom("java-server").build();
        }
    }

    public static void main(String[] args) throws Exception {
        TypeRegistry.register("demo.EchoReq", EchoReq.class);
        TypeRegistry.register("demo.EchoResp", EchoResp.class);
        if (args.length == 1 && "provider".equals(args[0])) {
            AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext(
                    RpcAutoConfiguration.class, Provider.class);
            ctx.registerShutdownHook();
            int port = ctx.getBean(RpcServer.class).getTransportServer().boundPort();
            System.out.println("READY " + port);
        } else if (args.length == 1 && "client".equals(args[0])) {
            try {
                runClient();
            } catch (Exception e) {
                e.printStackTrace(System.err);
                System.exit(1);
            }
            // The one-shot CLI also owns the JVM containing the shared Netty event loops.
            System.exit(0);
        } else {
            throw new IllegalArgumentException("usage: EchoDemo provider | client");
        }
    }

    private static void runClient() throws Exception {
        RpcClient client = new RpcClient(new NativeTransportFactory(), new SerializerFactory(),
                new DefaultContextMapper(), SerializeType.PROTOBUF);
        try {
            RpcRequest request = new RpcRequest();
            request.setServiceKey(ServiceKeyUtil.build("default", EchoService.class.getName(), "1.0.0"));
            request.setMethodName("echo");
            request.setParameterTypeNames(new String[]{"demo.EchoReq"});
            request.setArguments(new Object[]{EchoReq.newBuilder().setMessage("hello").build()});
            InstanceInfo provider = new InstanceInfo().setHost("127.0.0.1").setPort(18888);
            EchoResp response = (EchoResp) client.invoke(provider, request, new InvocationContext(), 5000)
                    .get(6, TimeUnit.SECONDS);
            System.out.println("OK " + response.getMessage() + "|" + response.getFrom());
        } finally {
            client.close();
        }
    }
}
