package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.core.BidiStream;
import com.meepio.middleware.rpc.core.BidiStreamReceiver;
import com.meepio.middleware.rpc.core.BidiStreamService;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.StreamSender;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.Test;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Java client-streaming 与双向流闭环测试。 */
public class BidiStreamingTest {

    private static final String SERVICE_KEY = "default/example.BidiStream:1.0.0";

    @Test
    public void echoesEveryMessageAndEndsAfterCloseSend() {
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    StreamReq request;
                    while ((request = receiver.receive(3000L)) != null) {
                        sender.send(new StreamResp("reply:" + request.getValue()));
                    }
                    sender.close();
                });
        try (Harness harness = Harness.start("echo", service)) {
            BidiStream<StreamResp> stream = harness.open("echo");
            for (int i = 1; i <= 3; i++) {
                stream.send(new StreamReq("m-" + i));
                assertEquals("reply:m-" + i, stream.receive(3000L).getValue());
            }
            stream.closeSend();
            assertNull(stream.receive(3000L));
        }
    }

    @Test
    public void clientStreamingAggregatesAfterHalfClose() {
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    StringBuilder values = new StringBuilder();
                    StreamReq request;
                    while ((request = receiver.receive(3000L)) != null) {
                        if (values.length() > 0) {
                            values.append(',');
                        }
                        values.append(request.getValue());
                    }
                    sender.send(new StreamResp("count:" + values));
                });
        try (Harness harness = Harness.start("collect", service)) {
            BidiStream<StreamResp> stream = harness.open("collect");
            stream.send(new StreamReq("a"));
            stream.send(new StreamReq("b"));
            stream.send(new StreamReq("c"));
            stream.closeSend();
            assertEquals("count:a,b,c", stream.receive(3000L).getValue());
            assertNull(stream.receive(3000L));
        }
    }

    @Test
    public void providerReadsInvocationContextForEverySession() {
        AtomicReference<String> traceId = new AtomicReference<String>();
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    traceId.set(InvocationContext.current().getTraceId());
                    StreamReq request = receiver.receive(3000L);
                    sender.send(new StreamResp(request.getValue()));
                });
        try (Harness harness = Harness.start("context", service)) {
            BidiStream<StreamResp> stream = harness.open("context",
                    InvocationContext.current().setTraceId("trace-bidi-1"));
            stream.send(new StreamReq("payload"));
            assertEquals("payload", stream.receive(3000L).getValue());
            stream.closeSend();
            assertNull(stream.receive(3000L));
            assertEquals("trace-bidi-1", traceId.get());
        }
    }

    @Test
    public void providerExceptionIsReturnedAsStreamReset() {
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    receiver.receive(3000L);
                    throw new RpcException(RpcErrorCode.BAD_REQUEST, "boom");
                });
        try (Harness harness = Harness.start("failure", service)) {
            BidiStream<StreamResp> stream = harness.open("failure");
            stream.send(new StreamReq("trigger"));
            RpcException error = assertThrows(RpcException.class,
                    () -> stream.receive(3000L));
            assertEquals(RpcErrorCode.BAD_REQUEST, error.getCode());
            assertEquals("boom", error.getMessage());
        }
    }

    @Test
    public void multipleStreamsOnOneConnectionStayIsolated() {
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    StreamReq request = receiver.receive(3000L);
                    sender.send(new StreamResp("reply:" + request.getValue()));
                });
        try (Harness harness = Harness.start("parallel", service)) {
            BidiStream<StreamResp> first = harness.open("parallel");
            BidiStream<StreamResp> second = harness.open("parallel");
            first.send(new StreamReq("first"));
            second.send(new StreamReq("second"));
            assertEquals("reply:second", second.receive(3000L).getValue());
            assertEquals("reply:first", first.receive(3000L).getValue());
            first.closeSend();
            second.closeSend();
            assertNull(first.receive(3000L));
            assertNull(second.receive(3000L));
        }
    }

    @Test
    public void sendAfterHalfCloseIsRejectedLocally() {
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    while (receiver.receive(3000L) != null) {
                        // Drain until CloseSend.
                    }
                    sender.close();
                });
        try (Harness harness = Harness.start("half-close", service)) {
            BidiStream<StreamResp> stream = harness.open("half-close");
            stream.closeSend();
            RpcException error = assertThrows(RpcException.class,
                    () -> stream.send(new StreamReq("late")));
            assertEquals(RpcErrorCode.BAD_REQUEST, error.getCode());
            assertNull(stream.receive(3000L));
        }
    }

    @Test
    public void clientCloseResetsProviderSession() throws Exception {
        CountDownLatch reset = new CountDownLatch(1);
        AtomicReference<RpcErrorCode> code = new AtomicReference<RpcErrorCode>();
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    try {
                        receiver.receive(5000L);
                    } catch (RpcException stopped) {
                        code.set(stopped.getCode());
                        reset.countDown();
                        throw stopped;
                    }
                });
        try (Harness harness = Harness.start("close", service)) {
            harness.open("close").close();
            assertTrue("provider did not observe stream reset", reset.await(10, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.BAD_REQUEST, code.get());
        }
    }

    @Test
    public void streamDeadlineFailsAndReleasesProvider() {
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> receiver.receive(5000L));
        try (Harness harness = Harness.start("timeout", service)) {
            BidiStream<StreamResp> stream = harness.open("timeout",
                    InvocationContext.current(), 150L);
            RpcException error = assertThrows(RpcException.class,
                    () -> stream.receive(3000L));
            assertEquals(RpcErrorCode.TIMEOUT, error.getCode());
        }
    }

    @Test
    public void providerDrainsBufferedMessagesBeforeQueueLimit() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        List<String> received = new ArrayList<String>();
        AtomicReference<RpcException> providerError = new AtomicReference<RpcException>();
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    entered.countDown();
                    release.await(10, TimeUnit.SECONDS);
                    try {
                        StreamReq request;
                        while ((request = receiver.receive(3000L)) != null) {
                            received.add(request.getValue());
                        }
                    } catch (RpcException failed) {
                        providerError.set(failed);
                    } finally {
                        done.countDown();
                    }
                });
        try (Harness harness = Harness.start("provider-overflow", service, 2, 64)) {
            BidiStream<StreamResp> stream = harness.open("provider-overflow");
            assertTrue("provider handler did not start", entered.await(10, TimeUnit.SECONDS));
            for (int i = 0; i < 8; i++) {
                try {
                    stream.send(new StreamReq("m-" + i));
                } catch (RpcException reset) {
                    break;
                }
            }

            RpcException clientError = assertThrows(RpcException.class,
                    () -> stream.receive(3000L));
            assertEquals(RpcErrorCode.LIMIT, clientError.getCode());
            assertEquals("pong:still-alive", harness.unary("still-alive"));

            release.countDown();
            assertTrue("provider handler did not finish", done.await(10, TimeUnit.SECONDS));
            assertEquals(Arrays.asList("m-0", "m-1"), received);
            assertEquals(RpcErrorCode.LIMIT, providerError.get().getCode());
        }
    }

    @Test
    public void providerBufferBudgetResetsStreamAndKeepsConnectionUsable() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<RpcException> providerError = new AtomicReference<RpcException>();
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    entered.countDown();
                    release.await(10, TimeUnit.SECONDS);
                    try {
                        while (receiver.receive(3000L) != null) {
                            // 缓冲区已超限，排空后应以 LIMIT 结束。
                        }
                    } catch (RpcException failed) {
                        providerError.set(failed);
                    } finally {
                        done.countDown();
                    }
                });
        // 8 字节预算装不下任意一条 StreamReq，首帧即触发字节上限。
        try (Harness harness = Harness.start("provider-buffer", service, 64, 64, 0, 8L)) {
            BidiStream<StreamResp> stream = harness.open("provider-buffer");
            assertTrue("provider handler did not start", entered.await(10, TimeUnit.SECONDS));
            try {
                stream.send(new StreamReq("payload-larger-than-budget"));
            } catch (RpcException reset) {
                // RST 可能先于本次 send 返回。
            }

            RpcException clientError = assertThrows(RpcException.class,
                    () -> stream.receive(3000L));
            assertEquals(RpcErrorCode.LIMIT, clientError.getCode());
            assertTrue(clientError.getMessage().contains("bidi receive buffer full"));
            assertEquals("pong:still-alive", harness.unary("still-alive"));

            release.countDown();
            assertTrue("provider handler did not finish", done.await(10, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.LIMIT, providerError.get().getCode());
        }
    }

    @Test
    public void providerKeepsAdmissionSlotUntilHandlerReturnsAfterReset() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch cancelled = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<RpcException> providerError = new AtomicReference<RpcException>();
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    entered.countDown();
                    try {
                        receiver.receive(3000L);
                    } catch (RpcException failed) {
                        providerError.set(failed);
                        cancelled.countDown();
                    }
                    release.await(10, TimeUnit.SECONDS);
                    done.countDown();
                });
        try (Harness harness = Harness.start("quota", service, 64, 64, 1)) {
            BidiStream<StreamResp> first = harness.open("quota");
            assertTrue("provider handler did not start", entered.await(10, TimeUnit.SECONDS));
            first.close();
            assertTrue("provider did not observe client reset", cancelled.await(10, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.BAD_REQUEST, providerError.get().getCode());

            BidiStream<StreamResp> rejected = harness.open("quota");
            RpcException limit = assertThrows(RpcException.class,
                    () -> rejected.receive(3000L));
            assertEquals(RpcErrorCode.LIMIT, limit.getCode());

            release.countDown();
            assertTrue("provider handler did not finish", done.await(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void consumerDrainsBufferedMessagesBeforeQueueLimit() throws Exception {
        CountDownLatch flooded = new CountDownLatch(1);
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    try {
                        for (int i = 0; i < 20; i++) {
                            sender.send(new StreamResp("m-" + i));
                        }
                    } catch (RpcException reset) {
                        // Consumer 的 LIMIT RST 会终止 sender，停止继续推送。
                    } finally {
                        flooded.countDown();
                    }
                });
        try (Harness harness = Harness.start("consumer-overflow", service, 64, 2)) {
            BidiStream<StreamResp> stream = harness.open("consumer-overflow");
            assertTrue("provider did not push messages", flooded.await(10, TimeUnit.SECONDS));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!stream.isClosed() && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertTrue("consumer receive queue did not overflow", stream.isClosed());
            assertEquals("m-0", stream.receive(3000L).getValue());
            assertEquals("m-1", stream.receive(3000L).getValue());
            RpcException error = assertThrows(RpcException.class,
                    () -> stream.receive(3000L));
            assertEquals(RpcErrorCode.LIMIT, error.getCode());
        }
    }

    @Test
    public void consumerBufferBudgetResetsStreamAndKeepsConnectionUsable() throws Exception {
        CountDownLatch reset = new CountDownLatch(1);
        AtomicReference<RpcException> providerError = new AtomicReference<RpcException>();
        String padding = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
        BidiStreamService<StreamReq, StreamResp> service =
                service((receiver, sender) -> {
                    try {
                        for (int i = 0; i < 20; i++) {
                            sender.send(new StreamResp("payload-" + i + "-" + padding));
                        }
                    } catch (RpcException failed) {
                        providerError.set(failed);
                        reset.countDown();
                        return;
                    }
                    try {
                        receiver.receive(5000L);
                    } catch (RpcException failed) {
                        providerError.set(failed);
                        reset.countDown();
                    }
                });
        // 64 条上限不动，只把字节预算收到约三帧。
        try (Harness harness = Harness.start("consumer-buffer", service, 64, 64, 0, 0L, 200L)) {
            BidiStream<StreamResp> stream = harness.open("consumer-buffer");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!stream.isClosed() && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertTrue("consumer receive buffer did not overflow", stream.isClosed());

            int drained = 0;
            RpcException clientError = null;
            while (clientError == null) {
                try {
                    if (stream.receive(3000L) == null) {
                        break;
                    }
                    drained++;
                } catch (RpcException failed) {
                    clientError = failed;
                }
            }
            assertTrue("consumer drained no buffered message", drained > 0);
            assertEquals(RpcErrorCode.LIMIT, clientError.getCode());
            assertTrue(clientError.getMessage().contains("bidi receive buffer full"));
            assertEquals("pong:still-alive", harness.unary("still-alive"));
            assertTrue("provider did not observe reset", reset.await(10, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.LIMIT, providerError.get().getCode());
        }
    }

    private static BidiStreamService<StreamReq, StreamResp> service(BidiHandler body) {
        return new BidiStreamService<StreamReq, StreamResp>() {
            @Override
            public StreamReq newClientMessage() {
                return new StreamReq();
            }

            @Override
            public void handle(BidiStreamReceiver<StreamReq> receiver, StreamSender sender) throws Exception {
                body.handle(receiver, sender);
            }
        };
    }

    private interface BidiHandler {
        void handle(BidiStreamReceiver<StreamReq> receiver, StreamSender sender) throws Exception;
    }

    private static final class Harness implements AutoCloseable {
        final RpcServer server;
        final RpcClient client;
        final InstanceInfo instance;

        private Harness(RpcServer server, RpcClient client, InstanceInfo instance) {
            this.server = server;
            this.client = client;
            this.instance = instance;
        }

        static Harness start(String method, BidiStreamService<StreamReq, StreamResp> service) {
            return start(method, service, 64, 64);
        }

        static Harness start(String method, BidiStreamService<StreamReq, StreamResp> service,
                             int providerQueue, int consumerQueue) {
            return start(method, service, providerQueue, consumerQueue, 0);
        }

        static Harness start(String method, BidiStreamService<StreamReq, StreamResp> service,
                             int providerQueue, int consumerQueue, int serviceLimit) {
            return start(method, service, providerQueue, consumerQueue, serviceLimit, 0L);
        }

        static Harness start(String method, BidiStreamService<StreamReq, StreamResp> service,
                             int providerQueue, int consumerQueue, int serviceLimit,
                             long providerBufferBytes) {
            return start(method, service, providerQueue, consumerQueue, serviceLimit,
                    providerBufferBytes, 0L);
        }

        static Harness start(String method, BidiStreamService<StreamReq, StreamResp> service,
                             int providerQueue, int consumerQueue, int serviceLimit,
                             long providerBufferBytes, long consumerBufferBytes) {
            SerializerFactory serializers = new SerializerFactory();
            NativeTransportFactory transports = new NativeTransportFactory();
            RpcServer server = new RpcServer(transports.createServer(0), serializers,
                    new DefaultContextMapper());
            server.setSendBackHook(new NativeResponseWriter());
            server.setBidiRecvQueue(providerQueue);
            if (providerBufferBytes > 0) {
                server.setBidiRecvBufferBytes(providerBufferBytes);
            }
            if (serviceLimit > 0) {
                server.setServiceMaxInflight(SERVICE_KEY, serviceLimit);
            }
            server.export(SERVICE_KEY, UnaryProbe.class, (UnaryProbe) value -> "pong:" + value);
            server.exportBidiStream(SERVICE_KEY, method, service);
            server.start(0);

            InstanceInfo instance = new InstanceInfo()
                    .setServiceKey(SERVICE_KEY)
                    .setHost("127.0.0.1")
                    .setPort(server.getTransportServer().boundPort())
                    .setTransportType("native")
                    .setWeight(1);
            RpcClient client = new RpcClient(transports, serializers,
                    new DefaultContextMapper(), SerializeType.HESSIAN2);
            client.setStreamRecvQueue(consumerQueue);
            if (consumerBufferBytes > 0) {
                client.setStreamRecvBufferBytes(consumerBufferBytes);
            }
            return new Harness(server, client, instance);
        }

        BidiStream<StreamResp> open(String method) {
            return open(method, InvocationContext.current());
        }

        BidiStream<StreamResp> open(String method, InvocationContext context) {
            return open(method, context, 10_000L);
        }

        BidiStream<StreamResp> open(String method, InvocationContext context, long timeoutMillis) {
            RpcRequest request = new RpcRequest();
            request.setServiceKey(SERVICE_KEY);
            request.setMethodName(method);
            request.setParameterTypeNames(new String[0]);
            request.setArguments(new Object[0]);
            return client.invokeBidiStream(instance, request, context, timeoutMillis, StreamResp.class);
        }

        String unary(String value) throws Exception {
            RpcRequest request = new RpcRequest();
            request.setServiceKey(SERVICE_KEY);
            request.setMethodName("ping");
            request.setParameterTypeNames(new String[]{String.class.getName()});
            request.setArguments(new Object[]{value});
            return (String) client.invoke(instance, request, new InvocationContext(), 3000)
                    .get(3, TimeUnit.SECONDS);
        }

        @Override
        public void close() {
            client.close();
            server.shutdownGracefully();
        }
    }

    public interface UnaryProbe {
        String ping(String value);
    }

    public static class StreamReq implements Serializable {
        private static final long serialVersionUID = 1L;
        private String value;

        public StreamReq() {
        }

        public StreamReq(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }
    }

    public static class StreamResp implements Serializable {
        private static final long serialVersionUID = 1L;
        private String value;

        public StreamResp() {
        }

        public StreamResp(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }
    }
}
