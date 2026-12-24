package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.observation.TraceProvider;
import com.meepio.middleware.rpc.observation.TraceSpan;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.security.AuthenticationException;
import com.meepio.middleware.rpc.serialize.Serializer;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Provider 端链路追踪：Span 名称、traceId/spanId 沿用、异常收尾、准入拒绝先收尾再回写。
 */
public class RpcServerTracingTest {

    private static final String SERVICE_KEY = "default/com.example.TraceEcho:1.0.0";
    private static final SerializerFactory SERIALIZERS = new SerializerFactory();

    interface Echo {
        String echo(String message);
    }

    @Test
    public void spanReusesInboundTraceIdsAndCoversHandler() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        BlockingQueue<Frame> responses = new LinkedBlockingQueue<Frame>();
        AtomicReference<String> handlerTraceId = new AtomicReference<String>();
        AtomicReference<String> handlerSpanId = new AtomicReference<String>();
        RpcServer server = newServer(transport, responses);
        server.setTraceProvider(tracer);
        server.export(SERVICE_KEY, Echo.class, (Echo) message -> {
            InvocationContext ctx = InvocationContext.current();
            handlerTraceId.set(ctx.getTraceId());
            handlerSpanId.set(ctx.getSpanId());
            return "hi " + message;
        });
        server.start(0);
        try {
            Map<String, String> attachments = new HashMap<String, String>();
            attachments.put(ProtocolConstants.ATTACH_TRACE_ID, "trace-abc");
            attachments.put(ProtocolConstants.ATTACH_SPAN_ID, "span-abc");
            transport.handler.accept(request("m1", attachments));

            Frame response = responses.poll(3, TimeUnit.SECONDS);
            assertNotNull("provider should answer", response);
            assertEquals("trace-abc", handlerTraceId.get());
            assertEquals("span-abc", handlerSpanId.get());
            assertEquals(SERVICE_KEY + "#echo", tracer.spans.get(0).name);
            assertTrue(tracer.spans.get(0).closed);
            assertNull(tracer.spans.get(0).error);
            assertEquals("hi m1", decode(response).getValue());
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void generatesTraceIdsWhenCallerDidNotSendThem() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        BlockingQueue<Frame> responses = new LinkedBlockingQueue<Frame>();
        AtomicReference<String> handlerTraceId = new AtomicReference<String>();
        AtomicReference<String> handlerSpanId = new AtomicReference<String>();
        RpcServer server = newServer(transport, responses);
        server.setTraceProvider(tracer);
        server.export(SERVICE_KEY, Echo.class, (Echo) message -> {
            InvocationContext ctx = InvocationContext.current();
            handlerTraceId.set(ctx.getTraceId());
            handlerSpanId.set(ctx.getSpanId());
            return message;
        });
        server.start(0);
        try {
            transport.handler.accept(request("m2", new HashMap<String, String>()));
            assertNotNull(responses.poll(3, TimeUnit.SECONDS));

            assertTrue("traceId: " + handlerTraceId.get(), handlerTraceId.get().matches("[0-9a-f]{32}"));
            assertTrue("spanId: " + handlerSpanId.get(), handlerSpanId.get().matches("[0-9a-f]{16}"));
            assertEquals(1, tracer.spans.size());
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void handlerFailureIsRecordedOnSpan() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        BlockingQueue<Frame> responses = new LinkedBlockingQueue<Frame>();
        RpcServer server = newServer(transport, responses);
        server.setTraceProvider(tracer);
        server.export(SERVICE_KEY, Echo.class, (Echo) message -> {
            throw new IllegalStateException("boom");
        });
        server.start(0);
        try {
            transport.handler.accept(request("m3", new HashMap<String, String>()));
            Frame response = responses.poll(3, TimeUnit.SECONDS);

            assertNotNull(response);
            assertTrue(decode(response).isHasError());
            assertTrue(tracer.spans.get(0).error instanceof IllegalStateException);
            assertTrue(tracer.spans.get(0).closed);
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void admissionRejectionClosesSpanBeforeWritingResponse() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        BlockingQueue<Frame> responses = new LinkedBlockingQueue<Frame>();
        AtomicBoolean handlerCalled = new AtomicBoolean(false);
        AtomicBoolean spanClosedWhenWriting = new AtomicBoolean(false);
        AtomicReference<Throwable> rejectionError = new AtomicReference<Throwable>();
        RpcServer server = newServer(transport, responses);
        server.setTraceProvider(tracer);
        server.setAuthenticator(request -> {
            throw new AuthenticationException("bad token");
        });
        server.setSendBackHook(frame -> {
            spanClosedWhenWriting.set(!tracer.spans.isEmpty() && tracer.spans.get(0).closed);
            rejectionError.set(tracer.spans.get(0).error);
            responses.add(frame);
        });
        server.export(SERVICE_KEY, Echo.class, (Echo) message -> {
            handlerCalled.set(true);
            return message;
        });
        server.start(0);
        try {
            transport.handler.accept(request("m4", new HashMap<String, String>()));
            Frame response = responses.poll(3, TimeUnit.SECONDS);

            assertNotNull(response);
            assertFalse("handler must not run on rejected call", handlerCalled.get());
            assertEquals("UNAUTHORIZED", decode(response).getErrorCode());
            assertTrue("span must be closed before the rejection response is written",
                    spanClosedWhenWriting.get());
            assertTrue(rejectionError.get() instanceof RpcException);
            assertEquals(RpcErrorCode.UNAUTHORIZED, ((RpcException) rejectionError.get()).getCode());
            assertEquals(SERVICE_KEY + "#echo", tracer.spans.get(0).name);
        } finally {
            server.shutdownGracefully();
        }
    }

    private static RpcServer newServer(CapturingTransport transport, BlockingQueue<Frame> responses) {
        RpcServer server = new RpcServer(transport, SERIALIZERS, new DefaultContextMapper());
        server.setSendBackHook(responses::add);
        return server;
    }

    private static Frame request(String message, Map<String, String> extraAttachments) {
        RpcRequest request = new RpcRequest();
        request.setServiceKey(SERVICE_KEY);
        request.setMethodName("echo");
        request.setParameterTypeNames(new String[]{String.class.getName()});
        request.setArguments(new Object[]{message});

        Serializer serializer = SERIALIZERS.get(SerializeType.HESSIAN2);
        Map<String, String> attachments = new HashMap<String, String>(extraAttachments);
        attachments.put(ProtocolConstants.ATTACH_SERVICE_KEY, SERVICE_KEY);
        attachments.put(ProtocolConstants.ATTACH_METHOD_NAME, "echo");
        return new Frame()
                .setFrameType(FrameType.REQUEST)
                .setSerializeType(SerializeType.HESSIAN2)
                .setRequestId(1L)
                .setBody(serializer.serialize(request))
                .setAttachments(attachments)
                .setInboundProtocol("native");
    }

    private static RpcResponse decode(Frame response) {
        return SERIALIZERS.get(response.getSerializeType()).deserialize(response.getBody(), RpcResponse.class);
    }

    private static final class CapturingTransport implements TransportServer {
        private Consumer<Frame> handler;

        @Override
        public void bind(int port, Consumer<Frame> onFrame) {
            this.handler = onFrame;
        }

        @Override
        public void shutdownGracefully() {
        }

        @Override
        public int boundPort() {
            return 0;
        }

        @Override
        public boolean isActive() {
            return handler != null;
        }
    }

    private static final class RecordingTracer implements TraceProvider {
        private final List<RecordingSpan> spans = new ArrayList<RecordingSpan>();

        @Override
        public TraceSpan startSpan(String name) {
            RecordingSpan span = new RecordingSpan(name);
            spans.add(span);
            return span;
        }

        @Override
        public String type() {
            return "recording";
        }
    }

    private static final class RecordingSpan implements TraceSpan {
        private final String name;
        private Throwable error;
        private boolean closed;

        private RecordingSpan(String name) {
            this.name = name;
        }

        @Override
        public void tag(String key, String value) {
        }

        @Override
        public void record(Throwable t) {
            this.error = t;
        }

        @Override
        public void close() {
            this.closed = true;
        }
    }
}
