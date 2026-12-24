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
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** 调用上下文在 unary 与 streaming 入站都能被业务读到。 */
public class ContextPropagationTest {

    private static final String SERVICE = "test/Context:1";

    public interface ContextService {
        String describe();
    }

    @Test
    public void unaryHandlerReadsTraceAndCustomMetadata() throws Exception {
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = server(serializers);
        try {
            RpcRequest request = request("describe");
            CompletableFuture<Frame> response = new CompletableFuture<Frame>();
            Frame frame = new Frame().setFrameType(FrameType.REQUEST).setSerializeType(SerializeType.JSON)
                    .setBody(serializers.get(SerializeType.JSON).serialize(request))
                    .setReplyWriter(response::complete);
            frame.addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, SERVICE);
            frame.addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, "describe");
            frame.addAttachment(ProtocolConstants.ATTACH_TRACE_ID, "trace-1");
            frame.addAttachment(ProtocolConstants.ATTACH_SPAN_ID, "span-1");
            frame.addAttachment(ProtocolConstants.ATTACH_GRAY_TAG, "gray-a");
            frame.addAttachment(ProtocolConstants.ATTACH_TENANT_ID, "tenant-9");
            frame.addAttachment("bizChannel", "app");
            server.getFrameProcessor().accept(frame);

            RpcResponse parsed = serializers.get(SerializeType.JSON)
                    .deserialize(response.get(5, TimeUnit.SECONDS).getBody(), RpcResponse.class);
            assertNotNull(parsed);
            assertEquals("trace-1|tenant-9|app|" + SERVICE + "|describe", parsed.getValue());
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void streamHandlerReadsCallContext() throws Exception {
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = server(serializers);
        server.exportStream(SERVICE, new StreamService<Object, Object>() {
            @Override
            public void handle(Object request, StreamSender sender) {
                InvocationContext ctx = InvocationContext.current();
                sender.send(ctx.getTraceId() + "|" + ctx.getTenantId());
                sender.close();
            }
        });
        try {
            List<Frame> replies = new ArrayList<Frame>();
            RpcRequest request = request("stream");
            Frame frame = new Frame().setFrameType(FrameType.STREAM_OPEN).setSerializeType(SerializeType.JSON)
                    .setStreamId(11).setRequestId(12)
                    .setBody(serializers.get(SerializeType.JSON).serialize(request))
                    .setReplyWriter(reply -> { synchronized (replies) { replies.add(reply); } });
            frame.addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, SERVICE);
            frame.addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, "stream");
            frame.addAttachment(ProtocolConstants.ATTACH_TRACE_ID, "stream-trace");
            frame.addAttachment(ProtocolConstants.ATTACH_TENANT_ID, "tenant-stream");
            server.getFrameProcessor().accept(frame);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (replies.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            synchronized (replies) {
                assertTrue("expected a stream data frame", !replies.isEmpty());
                assertEquals(FrameType.STREAM_DATA, replies.get(0).getFrameType());
                // 流式 data 帧的 body 是消息本身，不套 RpcResponse 外壳
                Object value = serializers.get(SerializeType.JSON)
                        .deserialize(replies.get(0).getBody(), String.class);
                assertEquals("stream-trace|tenant-stream", value);
            }
        } finally {
            server.shutdownGracefully();
        }
    }

    private static RpcServer server(SerializerFactory serializers) {
        RpcServer server = new RpcServer(new NativeTransportFactory().createServer(0), serializers,
                new DefaultContextMapper());
        server.export(SERVICE, ContextService.class, new ContextService() {
            @Override
            public String describe() {
                InvocationContext ctx = InvocationContext.current();
                return ctx.getTraceId() + "|" + ctx.getTenantId() + "|" + ctx.getExt().get("bizChannel")
                        + "|" + ctx.getServiceKey() + "|" + ctx.getMethodName();
            }
        });
        return server;
    }

    private static RpcRequest request(String method) {
        RpcRequest request = new RpcRequest();
        request.setServiceKey(SERVICE);
        request.setMethodName(method);
        request.setArguments(new Object[0]);
        return request;
    }
}
