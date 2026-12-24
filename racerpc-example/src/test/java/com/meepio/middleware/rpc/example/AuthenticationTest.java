package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.StreamSender;
import com.meepio.middleware.rpc.core.StreamService;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.security.AclAccessPolicy;
import com.meepio.middleware.rpc.security.StaticTokenAuthenticator;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** 认证与授权端到端覆盖：缺失/非法 token、方法级 ACL、可信主体透传、流式请求拒绝。 */
public class AuthenticationTest {

    private static final String SERVICE = "test/Secure:1";

    public interface SecureService {
        String whoAmI();
        String adminOnly();
    }

    @Test
    public void rejectsMissingAndInvalidTokens() throws Exception {
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = server(serializers);
        try {
            assertEquals("UNAUTHORIZED", call(server, serializers, "whoAmI", null).get(5, TimeUnit.SECONDS).getErrorCode());
            assertEquals("UNAUTHORIZED", call(server, serializers, "whoAmI", "wrong-token").get(5, TimeUnit.SECONDS).getErrorCode());
            // 未知方法也先认证，未认证调用方无法探测方法是否存在。
            assertEquals("UNAUTHORIZED", call(server, serializers, "unexported", null).get(5, TimeUnit.SECONDS).getErrorCode());
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void enforcesMethodAclAndExposesVerifiedCaller() throws Exception {
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = server(serializers);
        try {
            RpcResponse allowed = call(server, serializers, "whoAmI", "orders-token").get(5, TimeUnit.SECONDS);
            assertEquals("orders-app", allowed.getValue());

            RpcResponse forbidden = call(server, serializers, "adminOnly", "orders-token").get(5, TimeUnit.SECONDS);
            assertEquals("FORBIDDEN", forbidden.getErrorCode());

            RpcResponse admin = call(server, serializers, "adminOnly", "admin-token").get(5, TimeUnit.SECONDS);
            assertEquals("admin-app", admin.getValue());
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void rejectsStreamingWithoutCredentials() throws Exception {
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = server(serializers);
        server.exportStream(SERVICE, new StreamService<Object, Object>() {
            @Override
            public void handle(Object request, StreamSender sender) {
                sender.send("chunk");
                sender.close();
            }
        });
        try {
            List<Frame> replies = new ArrayList<Frame>();
            RpcRequest request = request("stream");
            Frame frame = new Frame().setFrameType(FrameType.STREAM_OPEN).setSerializeType(SerializeType.JSON)
                    .setStreamId(7).setRequestId(8)
                    .setBody(serializers.get(SerializeType.JSON).serialize(request))
                    .setReplyWriter(frame1 -> { synchronized (replies) { replies.add(frame1); } });
            server.getFrameProcessor().accept(frame);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (replies.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            synchronized (replies) {
                assertTrue("expected a stream reset", !replies.isEmpty());
                Frame reset = replies.get(0);
                assertEquals(FrameType.STREAM_RST, reset.getFrameType());
                assertEquals("UNAUTHORIZED", reset.getAttachment("errorCode"));
            }
        } finally {
            server.shutdownGracefully();
        }
    }

    private static RpcServer server(SerializerFactory serializers) {
        RpcServer server = new RpcServer(new NativeTransportFactory().createServer(0), serializers,
                new DefaultContextMapper());
        Map<String, String> tokens = new HashMap<String, String>();
        tokens.put("orders-token", "orders-app");
        tokens.put("admin-token", "admin-app");
        server.setAuthenticator(new StaticTokenAuthenticator(tokens));
        server.setAccessPolicy(AclAccessPolicy.builder()
                .allow("orders-app", SERVICE + "#whoAmI")
                .allow("admin-app", SERVICE)
                .build());
        server.export(SERVICE, SecureService.class, new SecureService() {
            @Override
            public String whoAmI() {
                return InvocationContext.current().getCaller();
            }

            @Override
            public String adminOnly() {
                return InvocationContext.current().getCaller();
            }
        });
        return server;
    }

    private static CompletableFuture<RpcResponse> call(RpcServer server, SerializerFactory serializers,
                                                       String method, String token) {
        RpcRequest request = request(method);
        CompletableFuture<Frame> response = new CompletableFuture<Frame>();
        Frame frame = new Frame().setFrameType(FrameType.REQUEST).setSerializeType(SerializeType.JSON)
                .setBody(serializers.get(SerializeType.JSON).serialize(request)).setReplyWriter(response::complete);
        frame.addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, SERVICE);
        frame.addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, method);
        if (token != null) {
            frame.addAttachment(ProtocolConstants.ATTACH_AUTH_TOKEN, token);
        }
        server.getFrameProcessor().accept(frame);
        return response.thenApply(f -> {
            RpcResponse parsed = serializers.get(SerializeType.JSON).deserialize(f.getBody(), RpcResponse.class);
            assertNotNull(parsed);
            return parsed;
        });
    }

    private static RpcRequest request(String method) {
        RpcRequest request = new RpcRequest();
        request.setServiceKey(SERVICE);
        request.setMethodName(method);
        request.setArguments(new Object[0]);
        return request;
    }
}
