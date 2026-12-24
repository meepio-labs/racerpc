package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.observation.NoopMetricsProvider;
import java.util.concurrent.atomic.AtomicInteger;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.observation.PrometheusMetricsProvider;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import io.prometheus.client.CollectorRegistry;
import org.junit.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.*;

public class MethodLoadMetricsTest {
    private static final String SERVICE = "test/Orders:1";
    private static final int QUERIES = 32;
    private final CollectorRegistry samples = new CollectorRegistry();

    public interface Orders {
        String exportReport() throws InterruptedException;
        String query();
    }

    @Test
    public void slowExportsDelayQueriesInTheSharedExecutor() throws Exception {
        int workers = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
        CountDownLatch exporting = new CountDownLatch(workers);
        CountDownLatch resume = new CountDownLatch(1);
        NativeTransportFactory transport = new NativeTransportFactory();
        SerializerFactory serializers = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        PrometheusMetricsProvider metrics = new PrometheusMetricsProvider(samples);
        RpcServer server = new RpcServer(transport.createServer(0), serializers, mapper);
        server.setMetricsProvider(metrics);
        server.setMaxInflight(workers + QUERIES);
        server.export(SERVICE, Orders.class, blockingOrders(exporting, resume));
        server.start(0);
        RpcClient client = new RpcClient(transport, serializers, mapper, SerializeType.JSON);
        client.setMetricsProvider(metrics);
        InstanceInfo dest = new InstanceInfo().setHost("127.0.0.1").setPort(server.getTransportServer().boundPort());
        try {
            // 冷 JVM 首次请求要加载序列化、Netty 和指标类，给足时间；后续断言仍按 5s 上限校验。
            timedQuery(client, dest).get(20, TimeUnit.SECONDS);
            List<Long> baseline = new ArrayList<>();
            for (int i = 0; i < QUERIES; i++) baseline.add(timedQuery(client, dest).get(5, TimeUnit.SECONDS));
            List<CompletableFuture<Object>> exports = new ArrayList<>();
            for (int i = 0; i < workers; i++) exports.add(call(client, dest, "exportReport"));
            assertTrue(exporting.await(5, TimeUnit.SECONDS));
            List<CompletableFuture<Long>> queries = new ArrayList<>();
            for (int i = 0; i < QUERIES; i++) queries.add(timedQuery(client, dest));
            await(() -> value("rpc_server_method_inflight", "query") == QUERIES);
            assertEquals(workers, value("rpc_server_method_inflight", "exportReport"), 0);
            try {
                call(client, dest, "query").get(5, TimeUnit.SECONDS);
                fail("expected capacity rejection");
            } catch (ExecutionException ex) {
                assertEquals(RpcErrorCode.LIMIT, ((RpcException) ex.getCause()).getCode());
            }
            assertEquals(1, value("rpc_server_overload_rejections_total", "query"), 0);
            assertEquals(1, samples.getSampleValue("rpc_client_requests_total", new String[]{"service","method","result"},
                    new String[]{SERVICE, "query", "error"}), 0);
            double queueBefore = value("rpc_server_queue_wait_seconds_sum", "query");
            Thread.sleep(200); // a known lower bound on every queued query's waiting time
            resume.countDown();
            List<Long> loaded = new ArrayList<>();
            for (CompletableFuture<Long> q : queries) loaded.add(q.get(5, TimeUnit.SECONDS));
            for (CompletableFuture<Object> f : exports) assertEquals("done", f.get(5, TimeUnit.SECONDS));
            await(() -> value("rpc_server_method_inflight", "query") == 0
                    && value("rpc_server_method_inflight", "exportReport") == 0);
            double addedWait = value("rpc_server_queue_wait_seconds_sum", "query") - queueBefore;
            assertTrue("queries did not wait behind exports", addedWait >= QUERIES * 0.19);
            assertEquals(2 * QUERIES + 1, value("rpc_server_queue_wait_seconds_count", "query"), 0);
            System.out.printf("query client P99 (n=%d per phase): baseline %.2f ms, saturated %.2f ms; mean queue wait %.2f ms%n",
                    QUERIES, p99Millis(baseline), p99Millis(loaded), 1000 * addedWait / QUERIES);

            // A pre-instrumentation client can omit routing attachments and still execute the real method.
            RpcRequest old = request("query");
            CompletableFuture<Frame> reply = new CompletableFuture<>();
            server.getFrameProcessor().accept(new Frame().setFrameType(FrameType.REQUEST).setSerializeType(SerializeType.JSON)
                    .setBody(serializers.get(SerializeType.JSON).serialize(old)).setReplyWriter(reply::complete));
            assertTrue(new String(reply.get(5, TimeUnit.SECONDS).getBody(), "UTF-8").contains("ok"));
            assertEquals(1, samples.getSampleValue("rpc_server_queue_wait_seconds_count",
                    new String[]{"service","method"}, new String[]{"unknown","unknown"}), 0);
        } finally {
            resume.countDown();
            client.close();
            server.shutdownGracefully();
        }
    }

    @Test
    public void methodQuotaProtectsQueryP99UnderMixedTcpLoad() throws Exception {
        CountDownLatch exporting = new CountDownLatch(2);
        CountDownLatch resume = new CountDownLatch(1);
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            Map<String, Object> props = new HashMap<>();
            props.put("rpc.governance.method-limits[0].service-key", SERVICE);
            props.put("rpc.governance.method-limits[0].method", "exportReport");
            props.put("rpc.governance.method-limits[0].max-inflight", 2);
            props.put("rpc.serialize.type", "JSON");
            props.put("rpc.transport.port", 0);
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("mixedLoad", props));
            ctx.register(RpcAutoConfiguration.class);
            ctx.refresh();
            RpcServer server = ctx.getBean(RpcServer.class);
            RpcClient client = ctx.getBean(RpcClient.class);
            server.setMetricsProvider(new PrometheusMetricsProvider(samples));
            server.setHandlerTimeout(0);
            server.export(SERVICE, Orders.class, blockingOrders(exporting, resume));
            server.start(0);
            InstanceInfo dest = new InstanceInfo().setHost("127.0.0.1").setPort(server.getTransportServer().boundPort());
            try {
                for (int i = 0; i < 32; i++) timedQuery(client, dest).get(5, TimeUnit.SECONDS);
                List<Long> baseline = new ArrayList<>();
                for (int batch = 0; batch < 100; batch++) {
                    List<CompletableFuture<Long>> queries = new ArrayList<>();
                    for (int i = 0; i < 4; i++) queries.add(timedQuery(client, dest));
                    collect(queries, baseline);
                }

                CompletableFuture<Object> first = call(client, dest, "exportReport");
                CompletableFuture<Object> second = call(client, dest, "exportReport");
                assertTrue(exporting.await(5, TimeUnit.SECONDS));
                List<Long> loaded = new ArrayList<>();
                List<Long> rejected = new ArrayList<>();
                for (int batch = 0; batch < 100; batch++) {
                    List<CompletableFuture<Long>> queries = new ArrayList<>();
                    List<CompletableFuture<Long>> excess = new ArrayList<>();
                    for (int i = 0; i < 4; i++) {
                        excess.add(timedRejection(client, dest));
                        queries.add(timedQuery(client, dest));
                    }
                    collect(queries, loaded);
                    collect(excess, rejected);
                    Thread.sleep(10);
                }
                assertFalse(first.isDone());
                assertFalse(second.isDone());
                assertEquals(2, value("rpc_server_method_inflight", "exportReport"), 0);
                assertEquals(2, value("rpc_server_queue_wait_seconds_count", "exportReport"), 0);
                assertEquals(rejected.size(), value("rpc_server_overload_rejections_total", "exportReport"), 0);
                double queryP99 = p99Millis(loaded);
                double limitP99 = p99Millis(rejected);
                double queryTarget = Double.parseDouble(System.getProperty("racerpc.test.queryP99Ms", "50"));
                double limitTarget = Double.parseDouble(System.getProperty("racerpc.test.limitP99Ms", "50"));
                System.out.printf("method quota=2, queries=%d (baseline P99 %.2f ms, mixed P99 %.2f ms), "
                                + "LIMIT=%d (P99 %.2f ms, max %.2f ms)%n",
                        loaded.size(), p99Millis(baseline), queryP99, rejected.size(), limitP99,
                        Collections.max(rejected) / 1_000_000.0);
                assertTrue("query P99 " + queryP99 + " ms exceeds " + queryTarget, queryP99 <= queryTarget);
                assertTrue("LIMIT P99 " + limitP99 + " ms exceeds " + limitTarget, limitP99 <= limitTarget);

                resume.countDown();
                assertEquals("done", first.get(5, TimeUnit.SECONDS));
                assertEquals("done", second.get(5, TimeUnit.SECONDS));
                await(() -> server.getInFlight() == 0);
                assertEquals("done", call(client, dest, "exportReport").get(5, TimeUnit.SECONDS));
            } finally {
                resume.countDown();
                client.close();
                server.shutdownGracefully();
            }
        }
    }

    private static CompletableFuture<Long> timedRejection(RpcClient client, InstanceInfo dest) {
        long start = System.nanoTime();
        return call(client, dest, "exportReport").handle((v, error) -> {
            Throwable cause = error instanceof CompletionException ? error.getCause() : error;
            assertTrue("expected RPC rejection, got " + cause, cause instanceof RpcException);
            assertEquals(RpcErrorCode.LIMIT, ((RpcException) cause).getCode());
            return System.nanoTime() - start;
        });
    }

    private static void collect(List<CompletableFuture<Long>> calls, List<Long> durations) throws Exception {
        for (CompletableFuture<Long> call : calls) durations.add(call.get(5, TimeUnit.SECONDS));
    }

    @Test
    public void legacyRequestsUseBodyRouteAndBothLimitsApply() throws Exception {
        CountDownLatch exporting = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = new RpcServer(new NativeTransportFactory().createServer(0), serializers, new DefaultContextMapper());
        String other = "test/Orders:2";
        Orders orders = blockingOrders(exporting, resume);
        server.export(SERVICE, Orders.class, orders);
        server.export(other, Orders.class, orders);
        server.setMethodMaxInflight(SERVICE, "exportReport", 1);
        server.setMaxInflight(2);
        try {
            CompletableFuture<RpcResponse> first = rawCall(server, serializers, SERVICE, "exportReport", null);
            assertTrue(exporting.await(5, TimeUnit.SECONDS));
            assertEquals("LIMIT", rawCall(server, serializers, SERVICE, "exportReport", null)
                    .get(5, TimeUnit.SECONDS).getErrorCode());
            assertEquals("BAD_REQUEST", rawCall(server, serializers, SERVICE, "exportReport", "query")
                    .get(5, TimeUnit.SECONDS).getErrorCode());
            await(() -> server.getInFlight() == 1);
            assertEquals("ok", rawCall(server, serializers, SERVICE, "query", null).get(5, TimeUnit.SECONDS).getValue());
            await(() -> server.getInFlight() == 1);
            CompletableFuture<RpcResponse> second = rawCall(server, serializers, other, "exportReport", "exportReport");
            assertEquals("LIMIT", rawCall(server, serializers, SERVICE, "query", null)
                    .get(5, TimeUnit.SECONDS).getErrorCode());
            resume.countDown();
            assertEquals("done", first.get(5, TimeUnit.SECONDS).getValue());
            assertEquals("done", second.get(5, TimeUnit.SECONDS).getValue());
        } finally {
            resume.countDown();
            server.shutdownGracefully();
        }
    }

    @Test
    public void timedOutExportHoldsMethodSlotUntilItReturns() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = new RpcServer(new NativeTransportFactory().createServer(0), serializers, new DefaultContextMapper());
        server.setMethodMaxInflight(SERVICE, "exportReport", 1);
        server.setHandlerTimeout(5000);
        server.setHandlerTimeout(SERVICE, null, 250);
        server.setHandlerTimeout(SERVICE, "query", 0);
        AtomicInteger completions = new AtomicInteger();
        server.setInterceptors(Collections.singletonList((stage, service, method, protocol, metadata, args) ->
                (value, error, nanos) -> {
                    if ("exportReport".equals(method) && error instanceof RpcException &&
                            ((RpcException) error).getCode() == RpcErrorCode.TIMEOUT && nanos > 0) {
                        completions.incrementAndGet();
                    } else if ("exportReport".equals(method) && "done".equals(value) && error == null) {
                        completions.incrementAndGet();
                    }
                }));
        server.setMetricsProvider(new PrometheusMetricsProvider(samples));
        server.export(SERVICE, Orders.class, new Orders() {
            public String query() { return "ok"; }
            public String exportReport() {
                entered.countDown();
                while (resume.getCount() > 0) {
                    try {
                        resume.await();
                    } catch (InterruptedException ignored) {
                        // Simulate a blocking operation that continues after the RPC timeout.
                    }
                }
                return "done";
            }
        });
        try {
            CompletableFuture<RpcResponse> first = rawCall(server, serializers, SERVICE, "exportReport", "exportReport");
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals("TIMEOUT", first.get(5, TimeUnit.SECONDS).getErrorCode());
            assertEquals("LIMIT", rawCall(server, serializers, SERVICE, "exportReport", "exportReport")
                    .get(5, TimeUnit.SECONDS).getErrorCode());
            assertEquals(1, completions.get());
            assertEquals(1.0, samples.getSampleValue("rpc_server_outcomes_total", new String[]{"service","method","outcome"},
                    new String[]{SERVICE,"exportReport","TIMEOUT"}), 0);
            resume.countDown();
            await(() -> server.getInFlight() == 0);
            assertEquals("done", rawCall(server, serializers, SERVICE, "exportReport", "exportReport")
                    .get(5, TimeUnit.SECONDS).getValue());
            assertEquals(2, completions.get());
        } finally {
            resume.countDown();
            server.shutdownGracefully();
        }
    }

    @Test
    public void serviceBudgetAndAdmissionSurviveExporterAndCompletionFailures() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = new RpcServer(new NativeTransportFactory().createServer(0), serializers, new DefaultContextMapper());
        server.export(SERVICE, Orders.class, blockingOrders(entered, release));
        String other = "test/Other:1";
        server.export(other, Orders.class, blockingOrders(entered, release));
        server.setMaxInflight(3);
        server.setServiceMaxInflight(SERVICE, 1);
        server.setMethodMaxInflight(SERVICE, "query", 3);
        server.setMetricsProvider(new NoopMetricsProvider() {
            public void setGauge(String key, double value, Map<String, String> tags) {
                throw new IllegalStateException("exporter unavailable");
            }
        });
        server.setInterceptors(Collections.singletonList((stage, service, method, protocol, metadata, args) ->
                (value, error, elapsed) -> { throw new IllegalStateException("observer unavailable"); }));
        try {
            CompletableFuture<RpcResponse> held = rawCall(server, serializers, SERVICE, "exportReport", null);
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertEquals("LIMIT", rawCall(server, serializers, SERVICE, "query", null).get().getErrorCode());
            assertEquals("ok", rawCall(server, serializers, other, "query", null).get().getValue());
            server.setAdmissions(Collections.singletonList((service, method, protocol, metadata) -> {
                throw new RpcException(RpcErrorCode.CIRCUIT, "probe rejected");
            }));
            int executed = server.getRequestsReceived();
            assertEquals("CIRCUIT", rawCall(server, serializers, other, "query", null).get().getErrorCode());
            assertEquals(executed, server.getRequestsReceived());
            release.countDown();
            assertEquals("done", held.get().getValue());
            await(() -> server.getInFlight() == 0);
        } finally {
            release.countDown();
            server.shutdownGracefully();
        }
    }

    @Test
    public void clientPoolAndProviderConnectionHaveIndependentLimits() throws Exception {
        NativeTransportFactory transport = new NativeTransportFactory();
        SerializerFactory serializers = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        RpcServer server = new RpcServer(transport.createServer(0), serializers, mapper);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        server.export(SERVICE, Orders.class, blockingOrders(entered, release));
        server.setMaxConnectionInflight(1);
        server.start(0);
        InstanceInfo dest = new InstanceInfo().setHost("127.0.0.1").setPort(server.getTransportServer().boundPort());
        InstanceInfo alias = new InstanceInfo().setHost("localhost").setPort(dest.getPort());
        RpcClient client = new RpcClient(transport, serializers, mapper, SerializeType.JSON);
        RpcClient other = new RpcClient(transport, serializers, mapper, SerializeType.JSON);
        client.setConnectionLimits(1, 2);
        other.setConnectionLimits(1, 1);
        try {
            CompletableFuture<Object> held = call(client, dest, "exportReport");
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertLimit(call(client, alias, "query"));
            assertEquals(1, client.getRequestsSent());
            assertLimit(call(client, dest, "query"));
            assertEquals(2, client.getRequestsSent());
            assertEquals("ok", call(other, dest, "query").get());
            CompletableFuture<Object> second = call(other, dest, "exportReport");
            await(() -> server.getInFlight() == 2);
            assertLimit(call(other, dest, "query"));
            assertEquals(2, other.getRequestsSent());
            release.countDown();
            assertEquals("done", held.get());
            assertEquals("done", second.get());
            assertEquals("ok", call(client, alias, "query").get());
        } finally {
            release.countDown();
            client.close();
            other.close();
            server.shutdownGracefully();
        }
    }

    @Test
    public void boundedQueueRejectsWhenInstanceLimitIsDisabled() throws Exception {
        int workers = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
        CountDownLatch entered = new CountDownLatch(workers);
        CountDownLatch release = new CountDownLatch(1);
        SerializerFactory serializers = new SerializerFactory();
        RpcServer server = new RpcServer(new NativeTransportFactory().createServer(0), serializers,
                new DefaultContextMapper(), java.util.EnumSet.of(SerializeType.JSON), 1);
        server.setMaxInflight(0);
        server.setMetricsProvider(new PrometheusMetricsProvider(samples));
        server.export(SERVICE, Orders.class, blockingOrders(entered, release));
        try {
            for (int i = 0; i < workers; i++) rawCall(server, serializers, SERVICE, "exportReport", "exportReport");
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            CompletableFuture<RpcResponse> queued = rawCall(server, serializers, SERVICE, "query", "query");
            assertEquals(1.0, samples.getSampleValue("rpc_server_queue_depth"), 0);
            assertEquals("LIMIT", rawCall(server, serializers, SERVICE, "query", "query").get().getErrorCode());
            release.countDown();
            assertEquals("ok", queued.get(3, TimeUnit.SECONDS).getValue());
            await(() -> server.getInFlight() == 0);
            assertEquals(0.0, samples.getSampleValue("rpc_server_queue_depth"), 0);
        } finally {
            release.countDown();
            server.shutdownGracefully();
        }
    }

    private static void assertLimit(CompletableFuture<?> future) {
        ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(3, TimeUnit.SECONDS));
        assertEquals(RpcErrorCode.LIMIT, ((RpcException) ex.getCause()).getCode());
    }

    private static CompletableFuture<RpcResponse> rawCall(RpcServer server, SerializerFactory serializers,
                                                          String service, String method, String headerMethod) {
        RpcRequest request = request(method);
        request.setServiceKey(service);
        CompletableFuture<Frame> response = new CompletableFuture<>();
        Frame frame = new Frame().setFrameType(FrameType.REQUEST).setSerializeType(SerializeType.JSON)
                .setBody(serializers.get(SerializeType.JSON).serialize(request)).setReplyWriter(response::complete);
        if (headerMethod != null) {
            frame.addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, service);
            frame.addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, headerMethod);
        }
        server.getFrameProcessor().accept(frame);
        return response.thenApply(f -> serializers.get(SerializeType.JSON).deserialize(f.getBody(), RpcResponse.class));
    }

    private static Orders blockingOrders(CountDownLatch exporting, CountDownLatch resume) {
        return new Orders() {
            public String query() { return "ok"; }
            public String exportReport() throws InterruptedException {
                exporting.countDown();
                resume.await();
                return "done";
            }
        };
    }

    private static RpcRequest request(String method) {
        RpcRequest r = new RpcRequest();
        r.setServiceKey(SERVICE);
        r.setMethodName(method);
        r.setArguments(new Object[0]);
        return r;
    }

    private static CompletableFuture<Object> call(RpcClient client, InstanceInfo dest, String method) {
        return client.invoke(dest, request(method), new InvocationContext(), 10000);
    }

    private static CompletableFuture<Long> timedQuery(RpcClient client, InstanceInfo dest) {
        long start = System.nanoTime();
        return call(client, dest, "query").thenApply(v -> {
            assertEquals("ok", v);
            return System.nanoTime() - start;
        });
    }

    private double value(String name, String method) {
        Double v = samples.getSampleValue(name, new String[]{"service","method"}, new String[]{SERVICE,method});
        return v == null ? -1 : v;
    }

    private static double p99Millis(List<Long> times) {
        Collections.sort(times);
        return times.get((int) Math.ceil(times.size() * 0.99) - 1) / 1_000_000.0;
    }

    private static void await(BooleanSupplier ready) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!ready.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(5);
        assertTrue("timed out waiting for method gauges", ready.getAsBoolean());
    }
}
