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
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.stream.StreamHandler;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 流式链路追踪：一条流一个 Span，STREAM_OPEN 开启，CLOSE/RST/超时/取消/断连一次性收尾。
 */
public class RpcStreamTracingTest {

    private static final String SERVICE_KEY = "default/com.example.StreamTrace:1.0.0";
    private static final SerializerFactory SERIALIZERS = new SerializerFactory();

    interface Unary {
        String echo(String message);
    }

    @Test
    public void providerServerStreamSpanCoversStreamAndCountsFrames() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        BlockingQueue<Frame> out = new LinkedBlockingQueue<Frame>();
        AtomicReference<String> handlerTraceId = new AtomicReference<String>();
        AtomicReference<String> handlerSpanId = new AtomicReference<String>();
        RpcServer server = newServer(transport, out, tracer);
        server.exportStream(SERVICE_KEY, (request, sender) -> {
            InvocationContext ctx = InvocationContext.current();
            handlerTraceId.set(ctx.getTraceId());
            handlerSpanId.set(ctx.getSpanId());
            sender.send("one");
            sender.send("two");
        });
        server.start(0);
        try {
            transport.handler.accept(streamOpen("scan", 11, new Object(), "trace-p", "span-p"));
            assertEquals(FrameType.STREAM_DATA, awaitFrame(out, FrameType.STREAM_DATA).getFrameType());
            assertEquals(FrameType.STREAM_CLOSE, awaitFrame(out, FrameType.STREAM_CLOSE).getFrameType());

            RecordingSpan span = awaitSpan(tracer, 0);
            assertEquals(SERVICE_KEY + "#scan", span.name);
            assertNull(span.error);
            assertEquals("trace-p", handlerTraceId.get());
            assertEquals("span-p", handlerSpanId.get());
            assertEquals("provider", span.tags.get("streamRole"));
            assertEquals("true", span.tags.get("stream"));
            assertEquals("2", span.tags.get("streamDataFrames"));
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void providerServerStreamSpanRecordsClientCancel() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        BlockingQueue<Frame> out = new LinkedBlockingQueue<Frame>();
        CountDownLatch streaming = new CountDownLatch(1);
        Object peer = new Object();
        RpcServer server = newServer(transport, out, tracer);
        server.exportStream(SERVICE_KEY, (request, sender) -> {
            for (int i = 0; i < 1000; i++) {
                sender.send("tick-" + i);
                streaming.countDown();
                Thread.sleep(10L);
            }
        });
        server.start(0);
        try {
            transport.handler.accept(streamOpen("watch", 12, peer, null, null));
            assertTrue("handler should start pushing", streaming.await(5, TimeUnit.SECONDS));
            assertNotNull(awaitFrame(out, FrameType.STREAM_DATA));

            transport.handler.accept(streamFrame(FrameType.STREAM_RST, 12, peer)
                    .addAttachment("error", "client cancelled: stream timeout"));

            RecordingSpan span = awaitSpan(tracer, 0);
            assertTrue("cancel must be recorded: " + span.error, span.error instanceof RpcException);
            assertEquals(RpcErrorCode.NETWORK, ((RpcException) span.error).getCode());
            assertEquals("client cancelled: stream timeout", span.error.getMessage());
            assertEquals("true", span.tags.get("stream"));
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void providerBidiSpanRecordsResetFromClient() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        BlockingQueue<Frame> out = new LinkedBlockingQueue<Frame>();
        CountDownLatch entered = new CountDownLatch(1);
        Object peer = new Object();
        RpcServer server = newServer(transport, out, tracer);
        server.exportBidiStream(SERVICE_KEY, "chat", new BidiStreamService<String, String>() {
            @Override
            public String newClientMessage() {
                return "";
            }

            @Override
            public void handle(BidiStreamReceiver<String> receiver, StreamSender sender) throws Exception {
                entered.countDown();
                receiver.receive(5000L);
            }
        });
        server.start(0);
        try {
            transport.handler.accept(streamOpen("chat", 13, peer, "trace-b", "span-b"));
            assertTrue("bidi handler should enter", entered.await(5, TimeUnit.SECONDS));

            transport.handler.accept(streamFrame(FrameType.STREAM_RST, 13, peer)
                    .addAttachment("errorCode", "BAD_REQUEST")
                    .addAttachment("error", "client gave up"));

            RecordingSpan span = awaitSpan(tracer, 0);
            assertEquals(SERVICE_KEY + "#chat", span.name);
            assertTrue("reset must be recorded: " + span.error, span.error instanceof RpcException);
            assertEquals(RpcErrorCode.BAD_REQUEST, ((RpcException) span.error).getCode());
            assertEquals("client gave up", span.error.getMessage());
            assertEquals("provider", span.tags.get("streamRole"));
            assertEquals("0", span.tags.get("streamDataFrames"));
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void providerStreamRejectionClosesSpanBeforeReset() throws Exception {
        final RecordingTracer tracer = new RecordingTracer();
        CapturingTransport transport = new CapturingTransport();
        final BlockingQueue<Frame> out = new LinkedBlockingQueue<Frame>();
        final AtomicBoolean spanClosedWhenWriting = new AtomicBoolean(false);
        final AtomicReference<Throwable> rejection = new AtomicReference<Throwable>();
        RpcServer server = new RpcServer(transport, SERIALIZERS, new DefaultContextMapper());
        server.setTraceProvider(tracer);
        server.setSendBackHook(frame -> {
            spanClosedWhenWriting.set(!tracer.spans.isEmpty() && tracer.spans.get(0).closed);
            rejection.set(tracer.spans.isEmpty() ? null : tracer.spans.get(0).error);
            out.add(frame);
        });
        server.exportStream(SERVICE_KEY, (request, sender) -> sender.send("never"));
        server.start(0);
        try {
            transport.handler.accept(streamOpen("default/com.example.Missing:1.0.0", "scan",
                    14, new Object(), null, null));
            Frame reset = awaitFrame(out, FrameType.STREAM_RST);

            assertEquals("BAD_REQUEST", reset.getAttachment("errorCode"));
            assertTrue("span must be closed before the RST is written", spanClosedWhenWriting.get());
            assertTrue("rejection must be recorded: " + rejection.get(), rejection.get() instanceof RpcException);
            assertEquals(RpcErrorCode.BAD_REQUEST, ((RpcException) rejection.get()).getCode());
            assertEquals("default/com.example.Missing:1.0.0#scan", tracer.spans.get(0).name);
            assertEquals("true", tracer.spans.get(0).tags.get("stream"));
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void consumerServerStreamSpanClosesOnComplete() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        FakeTransportFactory factory = new FakeTransportFactory();
        RpcClient client = client(factory, tracer);
        final CountDownLatch completed = new CountDownLatch(1);
        final List<String> received = new ArrayList<String>();
        client.invokeStream(instance(), request("scan"), null, 5000L, handler(received, completed, null));

        Frame open = awaitFrame(factory.transport.sent, FrameType.STREAM_OPEN);
        String traceId = open.getAttachment(ProtocolConstants.ATTACH_TRACE_ID);
        assertTrue("traceId: " + traceId, traceId != null && traceId.matches("[0-9a-f]{32}"));
        assertTrue(open.getAttachment(ProtocolConstants.ATTACH_SPAN_ID).matches("[0-9a-f]{16}"));

        factory.transport.inbound(streamFrame(FrameType.STREAM_DATA, open.getStreamId(), null)
                .setRequestId(open.getRequestId()).setSequence(1).setBody(body("a")));
        factory.transport.inbound(streamFrame(FrameType.STREAM_DATA, open.getStreamId(), null)
                .setRequestId(open.getRequestId()).setSequence(2).setBody(body("b")));
        factory.transport.inbound(streamFrame(FrameType.STREAM_CLOSE, open.getStreamId(), null)
                .setRequestId(open.getRequestId()));

        assertTrue("stream should complete", completed.await(5, TimeUnit.SECONDS));
        assertEquals("[a, b]", received.toString());
        RecordingSpan span = awaitSpan(tracer, 0);
        assertEquals(SERVICE_KEY + "#scan", span.name);
        assertNull(span.error);
        assertEquals("consumer", span.tags.get("streamRole"));
        assertEquals(traceId, span.tags.get("traceId"));
        assertEquals("2", span.tags.get("streamDataFrames"));
        assertEquals(1, span.closes.get());
        client.close();
    }

    @Test
    public void consumerServerStreamTimeoutEndsSpanOnce() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        FakeTransportFactory factory = new FakeTransportFactory();
        RpcClient client = client(factory, tracer);
        final CountDownLatch failed = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<Throwable>();
        client.invokeStream(instance(), request("scan"), new InvocationContext(), 60L,
                handler(new ArrayList<String>(), failed, error));

        awaitFrame(factory.transport.sent, FrameType.STREAM_OPEN);
        assertTrue("handler should be told about the timeout", failed.await(5, TimeUnit.SECONDS));
        assertTrue(error.get() instanceof RpcException);
        assertEquals(RpcErrorCode.TIMEOUT, ((RpcException) error.get()).getCode());
        assertEquals(FrameType.STREAM_RST,
                awaitFrame(factory.transport.sent, FrameType.STREAM_RST).getFrameType());

        RecordingSpan span = awaitSpan(tracer, 0);
        assertTrue(span.error instanceof RpcException);
        assertEquals(RpcErrorCode.TIMEOUT, ((RpcException) span.error).getCode());
        assertEquals(1, span.closes.get());
        client.close();
    }

    @Test
    public void consumerBidiSpanEndsOnReset() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        FakeTransportFactory factory = new FakeTransportFactory();
        RpcClient client = client(factory, tracer);
        BidiStream<String> stream = client.invokeBidiStream(instance(), request("chat"), null, 5000L,
                String.class);
        Frame open = awaitFrame(factory.transport.sent, FrameType.STREAM_OPEN);
        assertNotNull(open.getAttachment(ProtocolConstants.ATTACH_TRACE_ID));

        factory.transport.inbound(streamFrame(FrameType.STREAM_RST, open.getStreamId(), null)
                .setRequestId(open.getRequestId())
                .addAttachment("errorCode", "BAD_REQUEST")
                .addAttachment("error", "provider failed"));

        RpcException failed = null;
        for (int i = 0; i < 50 && failed == null; i++) {
            try {
                if (stream.receive(100L) == null) {
                    break;
                }
            } catch (RpcException reset) {
                failed = reset;
            }
        }
        assertNotNull("bidi receive should expose the reset", failed);
        assertEquals(RpcErrorCode.BAD_REQUEST, failed.getCode());

        RecordingSpan span = awaitSpan(tracer, 0);
        assertTrue(span.error instanceof RpcException);
        assertEquals(RpcErrorCode.BAD_REQUEST, ((RpcException) span.error).getCode());
        assertEquals("consumer", span.tags.get("streamRole"));
        assertEquals(1, span.closes.get());
        client.close();
    }

    @Test
    public void consumerSpanEndsOnConnectionLoss() throws Exception {
        RecordingTracer tracer = new RecordingTracer();
        FakeTransportFactory factory = new FakeTransportFactory();
        RpcClient client = client(factory, tracer);
        final CountDownLatch failed = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<Throwable>();
        client.invokeStream(instance(), request("scan"), null, 0L,
                handler(new ArrayList<String>(), failed, error));
        awaitFrame(factory.transport.sent, FrameType.STREAM_OPEN);

        client.close();

        assertTrue(failed.await(5, TimeUnit.SECONDS));
        RecordingSpan span = awaitSpan(tracer, 0);
        assertTrue(span.error instanceof RpcException);
        assertEquals(RpcErrorCode.NETWORK, ((RpcException) span.error).getCode());
        assertEquals(1, span.closes.get());
    }

    private static RpcClient client(FakeTransportFactory factory, TraceProvider tracer) {
        RpcClient client = new RpcClient(factory, SERIALIZERS, new DefaultContextMapper(),
                SerializeType.HESSIAN2);
        client.setTraceProvider(tracer);
        return client;
    }

    private static InstanceInfo instance() {
        return new InstanceInfo().setServiceKey(SERVICE_KEY)
                .setHost("127.0.0.1").setPort(19000).setTransportType("native");
    }

    private static RpcRequest request(String method) {
        return request(SERVICE_KEY, method);
    }

    private static RpcRequest request(String serviceKey, String method) {
        RpcRequest request = new RpcRequest();
        request.setServiceKey(serviceKey);
        request.setMethodName(method);
        request.setParameterTypeNames(new String[]{String.class.getName()});
        request.setArguments(new Object[]{"arg"});
        return request;
    }

    private static StreamHandler handler(final List<String> received, final CountDownLatch done,
                                         final AtomicReference<Throwable> error) {
        return new StreamHandler() {
            @Override
            public void onData(int sequence, byte[] data) {
                received.add(String.valueOf(SERIALIZERS.get(SerializeType.HESSIAN2)
                        .deserialize(data, String.class)));
            }

            @Override
            public void onComplete() {
                done.countDown();
            }

            @Override
            public void onError(Throwable cause) {
                if (error != null) {
                    error.set(cause);
                }
                done.countDown();
            }

            @Override
            public void onOpen(int streamId) {
            }
        };
    }

    private static byte[] body(String value) {
        return SERIALIZERS.get(SerializeType.HESSIAN2).serialize(value);
    }

    private static RpcServer newServer(CapturingTransport transport, BlockingQueue<Frame> out,
                                       TraceProvider tracer) {
        RpcServer server = new RpcServer(transport, SERIALIZERS, new DefaultContextMapper());
        server.setTraceProvider(tracer);
        server.setSendBackHook(out::add);
        return server;
    }

    private static Frame streamOpen(String method, int streamId, Object connection,
                                    String traceId, String spanId) {
        return streamOpen(SERVICE_KEY, method, streamId, connection, traceId, spanId);
    }

    private static Frame streamOpen(String serviceKey, String method, int streamId, Object connection,
                                    String traceId, String spanId) {
        Map<String, String> attachments = new LinkedHashMap<String, String>();
        attachments.put(ProtocolConstants.ATTACH_SERVICE_KEY, serviceKey);
        attachments.put(ProtocolConstants.ATTACH_METHOD_NAME, method);
        if (traceId != null) {
            attachments.put(ProtocolConstants.ATTACH_TRACE_ID, traceId);
        }
        if (spanId != null) {
            attachments.put(ProtocolConstants.ATTACH_SPAN_ID, spanId);
        }
        RpcRequest request = request(serviceKey, method);
        return new Frame()
                .setFrameType(FrameType.STREAM_OPEN)
                .setSerializeType(SerializeType.HESSIAN2)
                .setStreamId(streamId)
                .setRequestId(9000L + streamId)
                .setBody(SERIALIZERS.get(SerializeType.HESSIAN2).serialize(request))
                .setAttachments(attachments)
                .setInboundProtocol("native")
                .setInboundConnection(connection);
    }

    private static Frame streamFrame(FrameType type, int streamId, Object connection) {
        Frame frame = new Frame()
                .setFrameType(type)
                .setSerializeType(SerializeType.HESSIAN2)
                .setStreamId(streamId)
                .setRequestId(9000L + streamId)
                .setAttachments(new HashMap<String, String>())
                .setInboundProtocol("native");
        if (connection != null) {
            frame.setInboundConnection(connection);
        }
        return frame;
    }

    private static Frame awaitFrame(BlockingQueue<Frame> frames, FrameType type) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            Frame frame = frames.poll(200L, TimeUnit.MILLISECONDS);
            if (frame != null && frame.getFrameType() == type) {
                return frame;
            }
        }
        throw new AssertionError("no " + type + " frame received");
    }

    private static RecordingSpan awaitSpan(RecordingTracer tracer, int index) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            synchronized (tracer.spans) {
                if (tracer.spans.size() > index && tracer.spans.get(index).closed) {
                    return tracer.spans.get(index);
                }
            }
            Thread.sleep(10L);
        }
        throw new AssertionError("stream span was not closed");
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

    private static final class FakeTransport implements Transport {
        final BlockingQueue<Frame> sent = new LinkedBlockingQueue<Frame>();
        private Consumer<Frame> inbound;
        private Runnable disconnect;
        private volatile boolean active = true;

        @Override
        public void send(Frame frame) {
            sent.add(frame);
        }

        @Override
        public void send(Frame frame, Consumer<Throwable> onWriteFailure) {
            sent.add(frame);
        }

        @Override
        public void onFrame(Consumer<Frame> callback) {
            this.inbound = callback;
        }

        @Override
        public int openStream(InvocationContext ctx) {
            return 0;
        }

        @Override
        public void closeStream(int streamId, boolean abnormal) {
        }

        @Override
        public void onDisconnect(Runnable callback) {
            this.disconnect = callback;
        }

        @Override
        public boolean isActive() {
            return active;
        }

        @Override
        public void close() {
            active = false;
            if (disconnect != null) {
                disconnect.run();
            }
        }

        void inbound(Frame frame) {
            inbound.accept(frame);
        }
    }

    private static final class FakeTransportFactory implements TransportFactory {
        final FakeTransport transport = new FakeTransport();

        @Override
        public Transport createClient(InstanceInfo instance) {
            return transport;
        }

        @Override
        public TransportServer createServer(int port) {
            throw new UnsupportedOperationException("client-only test transport");
        }

        @Override
        public String type() {
            return "native";
        }
    }

    private static final class RecordingTracer implements TraceProvider {
        private final List<RecordingSpan> spans = new ArrayList<RecordingSpan>();

        @Override
        public TraceSpan startSpan(String name) {
            RecordingSpan span = new RecordingSpan(name);
            synchronized (spans) {
                spans.add(span);
            }
            return span;
        }

        @Override
        public String type() {
            return "recording";
        }
    }

    private static final class RecordingSpan implements TraceSpan {
        private final String name;
        private final Map<String, String> tags = new LinkedHashMap<String, String>();
        private final java.util.concurrent.atomic.AtomicInteger closes =
                new java.util.concurrent.atomic.AtomicInteger();
        private volatile Throwable error;
        private volatile boolean closed;

        private RecordingSpan(String name) {
            this.name = name;
        }

        @Override
        public void tag(String key, String value) {
            tags.put(key, value);
        }

        @Override
        public void record(Throwable t) {
            this.error = t;
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            this.closed = true;
        }
    }
}
