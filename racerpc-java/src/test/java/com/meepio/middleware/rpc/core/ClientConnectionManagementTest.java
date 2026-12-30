package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * 客户端连接管理改造测试：singleflight、连接超时隔离、调用 deadline、pending 限流/等待队列、
 * 预热与注册中心快照联动。
 */
public class ClientConnectionManagementTest {

    private static final String SERVICE_KEY = "test/Conn:1";
    private static final SerializerFactory SERIALIZERS = new SerializerFactory();

    @Test
    public void concurrentInvokesShareSingleConnect() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(true);
        RpcClient client = newClient(factory);
        try {
            InstanceInfo inst = instance("h1", 7101);
            List<CompletableFuture<Object>> calls = new ArrayList<CompletableFuture<Object>>();
            for (int i = 0; i < 32; i++) {
                calls.add(client.invoke(inst, request("echo"), new InvocationContext(), 2000L));
            }
            for (CompletableFuture<Object> call : calls) {
                assertEquals("ok", call.get(5, TimeUnit.SECONDS));
            }
            assertEquals("singleflight should connect only once", 1, factory.createCalls.get());
        } finally {
            client.close();
        }
    }

    @Test
    public void slowConnectDoesNotBlockOtherAddresses() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(true);
        factory.hang("slow:7201");
        RpcClient client = newClient(factory);
        client.setConnectTimeoutMillis(150L);
        try {
            InstanceInfo slow = instance("slow", 7201);
            InstanceInfo fast = instance("fast", 7202);
            CompletableFuture<Object> slowCall = client.invoke(slow, request("echo"), new InvocationContext(), 1000L);
            CompletableFuture<Object> fastCall = client.invoke(fast, request("echo"), new InvocationContext(), 1000L);
            assertEquals("ok", fastCall.get(1, TimeUnit.SECONDS));
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> slowCall.get(2, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.TIMEOUT, ((RpcException) ex.getCause()).getCode());
        } finally {
            client.close();
        }
    }

    @Test
    public void invocationDeadlineBoundsConnectWait() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(true);
        factory.hang("slow:7301");
        RpcClient client = newClient(factory);
        client.setConnectTimeoutMillis(5000L);
        try {
            InstanceInfo slow = instance("slow", 7301);
            long start = System.nanoTime();
            CompletableFuture<Object> call = client.invoke(slow, request("echo"), new InvocationContext(), 120L);
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> call.get(2, TimeUnit.SECONDS));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertEquals(RpcErrorCode.TIMEOUT, ((RpcException) ex.getCause()).getCode());
            assertTrue("elapsed ms = " + elapsedMs, elapsedMs < 2000L);
        } finally {
            client.close();
        }
    }

    @Test
    public void pendingLimitRejectsImmediatelyByDefault() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(false);
        RpcClient client = newClient(factory);
        client.setConnectionLimits(8, 1);
        try {
            InstanceInfo inst = instance("h1", 7401);
            CompletableFuture<Object> first = client.invoke(inst, request("echo"), new InvocationContext(), 2000L);
            FakeTransport transport = awaitTransport(factory, inst.address());
            Frame req1 = takeRequest(transport);
            CompletableFuture<Object> second = client.invoke(inst, request("echo"), new InvocationContext(), 2000L);
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> second.get(2, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.LIMIT, ((RpcException) ex.getCause()).getCode());
            transport.reply(req1, "first");
            assertEquals("first", first.get(2, TimeUnit.SECONDS));
        } finally {
            client.close();
        }
    }

    @Test
    public void pendingWaitQueueAllowsQueuedRequestAfterRelease() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(false);
        RpcClient client = newClient(factory);
        client.setConnectionLimits(8, 1);
        client.setPendingWaitPolicy(2000L, 4);
        try {
            InstanceInfo inst = instance("h1", 7501);
            CompletableFuture<Object> first = client.invoke(inst, request("echo"), new InvocationContext(), 2000L);
            FakeTransport transport = awaitTransport(factory, inst.address());
            Frame req1 = takeRequest(transport);
            CompletableFuture<Object> second = client.invoke(inst, request("echo"), new InvocationContext(), 2000L);
            assertFalse("second request should wait for pending slot", second.isDone());
            transport.reply(req1, "first");
            assertEquals("first", first.get(2, TimeUnit.SECONDS));
            Frame req2 = takeRequest(transport);
            transport.reply(req2, "second");
            assertEquals("second", second.get(2, TimeUnit.SECONDS));
        } finally {
            client.close();
        }
    }

    @Test
    public void pendingWaitQueueHonorsWaitBudgetAndQueueCapacity() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(false);
        RpcClient client = newClient(factory);
        client.setConnectionLimits(8, 1);
        client.setPendingWaitPolicy(120L, 1);
        try {
            InstanceInfo inst = instance("h1", 7601);
            CompletableFuture<Object> first = client.invoke(inst, request("echo"), new InvocationContext(), 2000L);
            FakeTransport transport = awaitTransport(factory, inst.address());
            Frame req1 = takeRequest(transport);
            CompletableFuture<Object> second = client.invoke(inst, request("echo"), new InvocationContext(), 400L);
            CompletableFuture<Object> third = client.invoke(inst, request("echo"), new InvocationContext(), 400L);
            ExecutionException thirdEx = assertThrows(ExecutionException.class,
                    () -> third.get(2, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.LIMIT, ((RpcException) thirdEx.getCause()).getCode());
            ExecutionException secondEx = assertThrows(ExecutionException.class,
                    () -> second.get(2, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.TIMEOUT, ((RpcException) secondEx.getCause()).getCode());
            transport.reply(req1, "first");
            assertEquals("first", first.get(2, TimeUnit.SECONDS));
        } finally {
            client.close();
        }
    }

    @Test
    public void onServiceViewRetiresRemovedInstanceAndRefreshesMetadata() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(true);
        RpcClient client = newClient(factory);
        try {
            InstanceInfo i1 = instance("h1", 7701);
            InstanceInfo i2 = instance("h2", 7702);
            client.onServiceView(SERVICE_KEY, Arrays.asList(i1, i2));
            await(() -> factory.transports.containsKey(i1.address()) && factory.transports.containsKey(i2.address()),
                    "warmup should connect both instances");
            FakeTransport t2 = factory.transports.get(i2.address());
            client.onServiceView(SERVICE_KEY, Collections.singletonList(i1));
            await(() -> !t2.active, "removed instance connection should be closed");
            int before = factory.createsFor(i2.address());
            client.onServiceView(SERVICE_KEY, Collections.singletonList(i1));
            Thread.sleep(120L);
            assertEquals("unchanged snapshot must not reconnect", before, factory.createsFor(i2.address()));
            assertEquals("ok", client.invoke(i2, request("echo"), new InvocationContext(), 2000L)
                    .get(2, TimeUnit.SECONDS));
            assertEquals(before + 1, factory.createsFor(i2.address()));
        } finally {
            client.close();
        }
    }

    @Test
    public void warmupReportCountsSuccessAndFailure() throws Exception {
        FakeTransportFactory factory = new FakeTransportFactory(true);
        factory.hang("bad:7999");
        RpcClient client = newClient(factory);
        client.setConnectTimeoutMillis(100L);
        try {
            RpcClient.WarmupReport report = client.warmup(
                    Arrays.asList(instance("good", 7998), instance("bad", 7999)), 2, 500L);
            assertEquals(2, report.getAttempted());
            assertEquals(1, report.getSucceeded());
            assertEquals(1, report.getFailed());
        } finally {
            client.close();
        }
    }

    // ------------------------------------------------------------------ helpers

    private static RpcClient newClient(FakeTransportFactory factory) {
        return new RpcClient(factory, SERIALIZERS, new DefaultContextMapper(), SerializeType.JSON);
    }

    private static InstanceInfo instance(String host, int port) {
        return new InstanceInfo().setServiceKey(SERVICE_KEY).setHost(host).setPort(port).setTransportType("native");
    }

    private static RpcRequest request(String method) {
        RpcRequest request = new RpcRequest();
        request.setServiceKey(SERVICE_KEY);
        request.setMethodName(method);
        request.setParameterTypeNames(new String[0]);
        request.setArguments(new Object[0]);
        return request;
    }

    private static FakeTransport awaitTransport(FakeTransportFactory factory, String address) throws Exception {
        await(() -> factory.transports.containsKey(address), "transport not created for " + address);
        return factory.transports.get(address);
    }

    private static Frame takeRequest(FakeTransport transport) throws Exception {
        Frame frame = transport.sent.poll(3, TimeUnit.SECONDS);
        assertTrue("request frame expected", frame != null && frame.getFrameType() == FrameType.REQUEST);
        return frame;
    }

    private static void await(java.util.function.BooleanSupplier condition, String message) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(10L);
        }
        throw new AssertionError(message);
    }

    private static final class FakeTransport implements Transport {
        final String address;
        final boolean autoReply;
        final BlockingQueue<Frame> sent = new LinkedBlockingQueue<Frame>();
        private final SerializerFactory serializers = new SerializerFactory();
        private Consumer<Frame> inbound;
        private Runnable disconnect;
        private volatile boolean active = true;

        FakeTransport(String address, boolean autoReply) {
            this.address = address;
            this.autoReply = autoReply;
        }

        @Override
        public void send(Frame frame) {
            send(frame, null);
        }

        @Override
        public void send(Frame frame, Consumer<Throwable> onWriteFailure) {
            sent.add(frame);
            if (autoReply && frame.getFrameType() == FrameType.REQUEST) {
                reply(frame, "ok");
            }
        }

        void reply(Frame request, String value) {
            byte[] body = serializers.get(SerializeType.JSON).serialize(RpcResponse.success(value));
            Frame reply = new Frame()
                    .setFrameType(FrameType.RESPONSE)
                    .setRequestId(request.getRequestId())
                    .setSerializeType(SerializeType.JSON)
                    .setBody(body);
            Consumer<Frame> handler = inbound;
            if (handler != null) handler.accept(reply);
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
            if (disconnect != null) disconnect.run();
        }
    }

    private static final class FakeTransportFactory implements TransportFactory {
        final AtomicInteger createCalls = new AtomicInteger();
        final ConcurrentHashMap<String, AtomicInteger> callsByAddress = new ConcurrentHashMap<String, AtomicInteger>();
        final ConcurrentHashMap<String, FakeTransport> transports = new ConcurrentHashMap<String, FakeTransport>();
        final Set<String> hangAddresses = ConcurrentHashMap.newKeySet();
        private final boolean autoReply;

        FakeTransportFactory(boolean autoReply) {
            this.autoReply = autoReply;
        }

        void hang(String address) {
            hangAddresses.add(address);
        }

        int createsFor(String address) {
            AtomicInteger count = callsByAddress.get(address);
            return count == null ? 0 : count.get();
        }

        @Override
        public Transport createClient(InstanceInfo instance) {
            throw new UnsupportedOperationException("test factory only supports createClientAsync");
        }

        @Override
        public CompletableFuture<Transport> createClientAsync(InstanceInfo instance) {
            createCalls.incrementAndGet();
            AtomicInteger count = callsByAddress.get(instance.address());
            if (count == null) {
                AtomicInteger created = new AtomicInteger();
                AtomicInteger raced = callsByAddress.putIfAbsent(instance.address(), created);
                count = raced == null ? created : raced;
            }
            count.incrementAndGet();
            if (hangAddresses.contains(instance.address())) {
                return new CompletableFuture<Transport>();
            }
            FakeTransport transport = new FakeTransport(instance.address(), autoReply);
            transports.put(instance.address(), transport);
            return CompletableFuture.completedFuture(transport);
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
}

