package com.meepio.middleware.rpc.example;

import com.meepio.demo.api.EchoProto.EchoReq;
import com.meepio.demo.api.EchoProto.EchoResp;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.UnaryAdmission;
import com.meepio.middleware.rpc.governance.sentinel.SentinelProviderAutoConfiguration;
import com.meepio.middleware.rpc.observation.PrometheusMetricsProvider;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import io.prometheus.client.CollectorRegistry;
import com.meepio.middleware.rpc.core.RegistryDiscovery;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.example.api.EchoService;
import com.meepio.middleware.rpc.example.api.HelloService;
import com.meepio.middleware.rpc.example.provider.HelloServiceImpl;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.spring.*;
import io.grpc.*;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ClientCalls;
import java.net.ServerSocket;
import java.util.*;
import java.util.concurrent.*;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.*;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.layered.TFramedTransport;
import org.junit.Test;
import org.springframework.beans.BeansException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import com.meepio.middleware.rpc.example.provider.ProviderApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Lazy;
import static org.junit.Assert.*;

public class ProviderProtocolsTest {
    private static final String KEY = ServiceKeyUtil.build("default", EchoService.class.getName(), "1.0.0");
    private static final MethodDescriptor<EchoReq, EchoResp> ECHO = MethodDescriptor.<EchoReq, EchoResp>newBuilder()
            .setFullMethodName("demo.EchoService/Echo").setType(MethodDescriptor.MethodType.UNARY)
            .setRequestMarshaller(ProtoUtils.marshaller(EchoReq.getDefaultInstance()))
            .setResponseMarshaller(ProtoUtils.marshaller(EchoResp.getDefaultInstance())).build();

    @RpcService(interfaceClass = EchoService.class)
    public static class Echo implements EchoService {
        CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        public EchoResp echo(EchoReq req) {
            if ("hold".equals(req.getMessage())) {
                entered.countDown();
                try { release.await(20, TimeUnit.SECONDS); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
            return EchoResp.newBuilder().setMessage(req.getMessage()).build();
        }
    }

    public static class Consumer {
        @RpcReferenced(interfaceClass = EchoService.class, timeoutMillis = 15000)
        EchoService echo;
    }

    private AnnotationConfigApplicationContext context(Map<String, Object> ports, Class<?>... beans) {
        return context(ports, 1, beans);
    }

    private AnnotationConfigApplicationContext context(Map<String, Object> ports, int quota, Class<?>... beans) {
        return context(ports, quota, Collections.emptyMap(), beans);
    }

    private AnnotationConfigApplicationContext context(Map<String, Object> ports, int quota,
                                                       Map<String, Object> governance, Class<?>... beans) {
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        Map<String, Object> props = new LinkedHashMap<>(governance);
        ports.forEach((name, port) -> props.put("rpc.provider.listeners." + name, port));
        props.put("rpc.serialize.type", "PROTOBUF");
        props.put("rpc.governance.method-limits[0].service-key", KEY);
        props.put("rpc.governance.method-limits[0].method", "echo");
        props.put("rpc.governance.method-limits[0].max-inflight", quota);
        ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", props));
        ctx.register(RpcAutoConfiguration.class);
        ctx.register(beans);
        ctx.refresh();
        return ctx;
    }

    private EchoResp call(ManagedChannel channel, EchoReq req) {
        return ClientCalls.blockingUnaryCall(channel, ECHO, CallOptions.DEFAULT.withDeadlineAfter(4, TimeUnit.SECONDS), req);
    }

    /**
     * 配额槽位在响应写回之后才归还，客户端读完响应立刻发下一个请求时可能撞上瞬时 LIMIT。
     * 这两条用例用 max-inflight=1 验证正常调用，所以先等服务端把槽位真正还回来。
     */
    private void awaitAdmissionReleased(AnnotationConfigApplicationContext ctx) throws InterruptedException {
        RpcServer server = ctx.getBean(RpcServer.class);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (server.getInFlight() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertEquals("server kept the admission slot after replying", 0, server.getInFlight());
    }

    @Test
    public void bothProtocolsShareBusinessAndQuotaAndUnregister() throws Exception {
        Map<String, Object> ports = new LinkedHashMap<>();
        ports.put("native", 0);
        ports.put("grpc-standard", 0);
        Registry registry;
        try (AnnotationConfigApplicationContext ctx = context(ports, Echo.class, Consumer.class, HelloServiceImpl.class)) {
            registry = ctx.getBean(Registry.class);
            assertEquals(2, registry.list(KEY).size());
            RegistryDiscovery discovery = ctx.getBean(RegistryDiscovery.class);
            List<InstanceInfo> nativeInstances = discovery.listInstances(KEY, "native");
            assertEquals(1, nativeInstances.size());
            int port = discovery.listInstances(KEY, "grpc-standard").get(0).getPort();
            assertNotEquals(port, nativeInstances.get(0).getPort());
            ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
            Echo provider = ctx.getBean(Echo.class);
            try {
                // An empty protobuf message is a valid gRPC request and response.
                assertEquals(EchoResp.getDefaultInstance(), call(channel, EchoReq.getDefaultInstance()));
                awaitAdmissionReleased(ctx);
                CompletableFuture<EchoResp> pending = CompletableFuture.supplyAsync(() -> ctx.getBean(Consumer.class)
                        .echo.echo(EchoReq.newBuilder().setMessage("hold").build()));
                assertTrue(provider.entered.await(10, TimeUnit.SECONDS));
                StatusRuntimeException busy = assertThrows(StatusRuntimeException.class,
                        () -> call(channel, EchoReq.getDefaultInstance()));
                assertEquals(Status.Code.RESOURCE_EXHAUSTED, busy.getStatus().getCode());
                provider.release.countDown();
                assertEquals("hold", pending.get(5, TimeUnit.SECONDS).getMessage());
            } finally {
                provider.release.countDown();
                channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }
        }
        assertTrue(registry.list(KEY).isEmpty());
    }

    @Test
    public void thriftUsesSharedQuotaAndSupportsStandardClients() throws Exception {
        Map<String, Object> ports = new LinkedHashMap<>();
        ports.put("thrift", 0);
        ports.put("native", 0);
        Registry registry;
        try (AnnotationConfigApplicationContext ctx = context(ports, Echo.class, Consumer.class, HelloServiceImpl.class)) {
            registry = ctx.getBean(Registry.class);
            int port = ctx.getBean(RegistryDiscovery.class).listInstances(KEY, "thrift").get(0).getPort();
            assertEquals(2, registry.list(KEY).size());
            Echo provider = ctx.getBean(Echo.class);
            try (TFramedTransport socket = new TFramedTransport(new TSocket("127.0.0.1", port, 3000))) {
                socket.open();
                TProtocol binary = new TBinaryProtocol(socket);
                TProtocol compact = new TCompactProtocol(socket);
                assertEquals("hello", thriftEcho(binary, "echo", 17, "hello"));
                awaitAdmissionReleased(ctx);
                assertEquals("", thriftEcho(compact, "EchoService:echo", 18, ""));
                awaitAdmissionReleased(ctx);
                TApplicationException unknown = assertThrows(TApplicationException.class,
                        () -> thriftEcho(compact, "missing", 19, ""));
                assertEquals(TApplicationException.UNKNOWN_METHOD, unknown.getType());
                awaitAdmissionReleased(ctx);
                CompletableFuture<EchoResp> pending = CompletableFuture.supplyAsync(() -> ctx.getBean(Consumer.class)
                        .echo.echo(EchoReq.newBuilder().setMessage("hold").build()));
                assertTrue(provider.entered.await(10, TimeUnit.SECONDS));
                TApplicationException busy = assertThrows(TApplicationException.class,
                        () -> thriftEcho(binary, "echo", 20, "busy"));
                assertTrue(busy.getMessage(), busy.getMessage().startsWith("LIMIT:"));
                provider.release.countDown();
                assertEquals("hold", pending.get(5, TimeUnit.SECONDS).getMessage());
                awaitAdmissionReleased(ctx);
                assertEquals("again", thriftEcho(binary, "echo", 21, "again"));
            } finally {
                provider.release.countDown();
            }
        }
        assertTrue(registry.list(KEY).isEmpty());
    }

    public interface Query {
        EchoResp query(EchoReq value);
    }

    public static class RecordAdmission implements UnaryAdmission {
        final Set<String> protocols = ConcurrentHashMap.newKeySet();
        public void check(String service, String method, String protocol, Map<String, String> metadata) {
            protocols.add(protocol);
        }
    }

    private String thriftOnSocket(int port, String value) throws TException {
        try (TFramedTransport peer = new TFramedTransport(new TSocket("127.0.0.1", port, 15000))) {
            peer.open();
            return thriftEcho(new TBinaryProtocol(peer), "echo", 1, value);
        }
    }

    @Test
    public void allThreeProtocolsShareQuotaWhileQueriesMeetTarget() throws Exception {
        Map<String, Object> ports = new LinkedHashMap<>();
        for (String protocol : Arrays.asList("native", "grpc-standard", "thrift")) ports.put(protocol, 0);
        // One slow call per protocol leaves a query worker even in the minimum four-thread pool.
        int quota = ports.size();
        try (AnnotationConfigApplicationContext ctx = context(ports, quota, Echo.class, Consumer.class, RecordAdmission.class)) {
            RegistryDiscovery discovery = ctx.getBean(RegistryDiscovery.class);
            InstanceInfo nativePeer = discovery.listInstances(KEY, "native").get(0);
            int grpc = discovery.listInstances(KEY, "grpc-standard").get(0).getPort();
            int thrift = discovery.listInstances(KEY, "thrift").get(0).getPort();
            RpcServer server = ctx.getBean(RpcServer.class);
            server.export(KEY, Query.class, (Query) req -> EchoResp.newBuilder().setMessage("ok").build());
            server.setHandlerTimeout(15000);
            RpcClient client = ctx.getBean(RpcClient.class);
            Echo echo = ctx.getBean(Echo.class);
            echo.entered = new CountDownLatch(quota);
            EchoReq hold = EchoReq.newBuilder().setMessage("hold").build();
            EchoReq probe = EchoReq.getDefaultInstance();
            ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", grpc).usePlaintext().build();
            ExecutorService workers = Executors.newFixedThreadPool(quota);
            CollectorRegistry samples = new CollectorRegistry();
            server.setMetricsProvider(new PrometheusMetricsProvider(samples));
            RpcRequest query = new RpcRequest();
            query.setServiceKey(KEY);
            query.setMethodName("query");
            query.setArguments(new Object[]{probe});
            List<Long> times = new ArrayList<>();
            try {
                for (int i = 0; i < 40; i++) client.invoke(nativePeer, query, new InvocationContext(), 3000).get();
                List<Future<String>> held = new ArrayList<>();
                EchoService nativeClient = ctx.getBean(Consumer.class).echo;
                held.add(workers.submit(() -> nativeClient.echo(hold).getMessage()));
                held.add(workers.submit(() -> ClientCalls.blockingUnaryCall(channel, ECHO,
                        CallOptions.DEFAULT.withDeadlineAfter(15, TimeUnit.SECONDS), hold).getMessage()));
                held.add(workers.submit(() -> thriftOnSocket(thrift, "hold")));
                assertTrue(echo.entered.await(10, TimeUnit.SECONDS));
                for (int i = 0; i < 100; i++) {
                    assertEquals(RpcErrorCode.LIMIT, assertThrows(RpcException.class, () -> nativeClient.echo(probe)).getCode());
                    assertEquals(Status.Code.RESOURCE_EXHAUSTED,
                            assertThrows(StatusRuntimeException.class, () -> call(channel, probe)).getStatus().getCode());
                    assertTrue(assertThrows(TApplicationException.class, () -> thriftOnSocket(thrift, "excess"))
                            .getMessage().startsWith("LIMIT:"));
                    long start = System.nanoTime();
                    EchoResp result = (EchoResp) client.invoke(nativePeer, query, new InvocationContext(), 3000).get();
                    times.add(System.nanoTime() - start);
                    assertEquals("ok", result.getMessage());
                }
                assertEquals(new HashSet<>(ports.keySet()), ctx.getBean(RecordAdmission.class).protocols);
                assertEquals(quota, samples.getSampleValue("rpc_server_method_inflight",
                        new String[]{"service","method"}, new String[]{KEY,"echo"}), 0);
                assertEquals(300.0, samples.getSampleValue("rpc_server_admission_rejections_total",
                        new String[]{"service","method","reason"}, new String[]{KEY,"echo","LIMIT"}), 0);
                for (String protocol : ports.keySet()) {
                    assertTrue(samples.getSampleValue("rpc_server_connections", new String[]{"protocol"},
                            new String[]{protocol}) >= 1);
                }
                Collections.sort(times);
                double p99 = times.get(98) / 1_000_000.0;
                System.out.printf("mixed native/gRPC/Thrift: held=%d, LIMIT=300, queries=100, query P99 %.2f ms%n", quota, p99);
                assertTrue("query P99 " + p99, p99 <= Double.parseDouble(System.getProperty("racerpc.test.queryP99Ms", "50")));
                echo.release.countDown();
                for (Future<String> task : held) assertEquals("hold", task.get(5, TimeUnit.SECONDS));
            } finally {
                echo.release.countDown();
                workers.shutdownNow();
                channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    public void sentinelAndConcurrencyRejectBeforeWorkAcrossAllListeners() throws Exception {
        Map<String, Object> ports = new LinkedHashMap<>();
        for (String protocol : Arrays.asList("native", "grpc-standard", "thrift")) ports.put(protocol, 0);
        // qps=0 isolates the Sentinel rejection. qps=2 给并发槽位留出余量，避免响应写回与
        // 槽位归还之间的瞬时窗口抢先返回并发 LIMIT；qps=10000 则用唯一槽位验证并发保护。
        for (int qps : new int[]{0, 2, 10000}) {
            int quota = qps == 2 ? 8 : 1;
            Map<String, Object> rules = new HashMap<>();
            rules.put("rpc.governance.sentinel.enabled", true);
            rules.put("rpc.governance.sentinel.rules[0].service-key", KEY);
            rules.put("rpc.governance.sentinel.rules[0].method", "echo");
            rules.put("rpc.governance.sentinel.rules[0].qps", qps);
            try (AnnotationConfigApplicationContext ctx = context(ports, quota, rules,
                    SentinelProviderAutoConfiguration.class, Consumer.class, Echo.class)) {
                RegistryDiscovery discovery = ctx.getBean(RegistryDiscovery.class);
                RpcServer server = ctx.getBean(RpcServer.class);
                server.export(KEY, Query.class, (Query) req -> EchoResp.newBuilder().setMessage("ok").build());
                RpcRequest query = new RpcRequest();
                query.setServiceKey(KEY);
                query.setMethodName("query");
                query.setArguments(new Object[]{EchoReq.getDefaultInstance()});
                RpcClient client = ctx.getBean(RpcClient.class);
                InstanceInfo peer = discovery.listInstances(KEY, "native").get(0);
                int grpc = discovery.listInstances(KEY, "grpc-standard").get(0).getPort();
                int thrift = discovery.listInstances(KEY, "thrift").get(0).getPort();
                EchoService proxy = ctx.getBean(Consumer.class).echo;
                Echo provider = ctx.getBean(Echo.class);
                ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", grpc).usePlaintext().build();
                CompletableFuture<EchoResp> held = null;
                try {
                    if (qps == 2) {
                        assertBurstIsolated(proxy, client, peer, query);
                        continue;
                    }
                    if (qps > 0) {
                        held = CompletableFuture.supplyAsync(() -> proxy.echo(EchoReq.newBuilder().setMessage("hold").build()));
                        assertTrue(provider.entered.await(4, TimeUnit.SECONDS));
                    }
                    int before = server.getRequestsReceived();
                    RpcException local = assertThrows(RpcException.class, () -> proxy.echo(EchoReq.getDefaultInstance()));
                    assertEquals(RpcErrorCode.LIMIT, local.getCode());
                    assertEquals(qps == 0, local.getMessage().contains("Sentinel"));
                    assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(StatusRuntimeException.class,
                            () -> call(channel, EchoReq.getDefaultInstance())).getStatus().getCode());
                    assertTrue(assertThrows(TApplicationException.class, () -> thriftOnSocket(thrift, "excess"))
                            .getMessage().startsWith("LIMIT:"));
                    assertEquals(before, server.getRequestsReceived());
                    EchoResp response = (EchoResp) client.invoke(peer, query, new InvocationContext(), 2000).get(3, TimeUnit.SECONDS);
                    assertEquals("ok", response.getMessage());
                    if (held != null) {
                        assertFalse(held.isDone());
                        provider.release.countDown();
                        assertEquals("hold", held.get(3, TimeUnit.SECONDS).getMessage());
                    }
                } finally {
                    provider.release.countDown();
                    channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
                }
            }
        }
    }

    private void assertBurstIsolated(EchoService limited, RpcClient client, InstanceInfo peer, RpcRequest query)
            throws Exception {
        for (int i = 0; i < 30; i++) client.invoke(peer, query, new InvocationContext(), 2000).get();
        EchoReq probe = EchoReq.getDefaultInstance();
        List<Long> rejectionTimes = new ArrayList<>();
        List<Long> queryTimes = new ArrayList<>();
        int allowed = 0;
        for (int i = 0; i < 100; i++) {
            long start = System.nanoTime();
            try {
                limited.echo(probe);
                allowed++;
            } catch (RpcException blocked) {
                assertEquals(RpcErrorCode.LIMIT, blocked.getCode());
                assertTrue(blocked.getMessage().contains("Sentinel"));
                rejectionTimes.add(System.nanoTime() - start);
            }
            start = System.nanoTime();
            EchoResp response = (EchoResp) client.invoke(peer, query, new InvocationContext(), 2000).get();
            queryTimes.add(System.nanoTime() - start);
            assertEquals("ok", response.getMessage());
        }
        assertTrue("positive QPS should admit requests", allowed >= 2);
        assertTrue("burst should trigger QPS protection", rejectionTimes.size() >= 50);
        double queryP99 = p99Millis(queryTimes);
        double limitP99 = p99Millis(rejectionTimes);
        System.out.printf("Sentinel 2 QPS: allowed=%d, LIMIT=%d, queries=100, query P99 %.2f ms, LIMIT P99 %.2f ms%n",
                allowed, rejectionTimes.size(), queryP99, limitP99);
        assertTrue("query P99 " + queryP99, queryP99 <= Double.parseDouble(System.getProperty("racerpc.test.queryP99Ms", "50")));
        assertTrue("LIMIT P99 " + limitP99, limitP99 <= Double.parseDouble(System.getProperty("racerpc.test.limitP99Ms", "50")));
    }

    private static double p99Millis(List<Long> nanos) {
        Collections.sort(nanos);
        return nanos.get((int) Math.ceil(nanos.size() * 0.99) - 1) / 1_000_000.0;
    }

    private String thriftEcho(TProtocol wire, String name, int seqid, String value) throws TException {
        wire.writeMessageBegin(new TMessage(name, TMessageType.CALL, seqid));
        wire.writeStructBegin(new TStruct("echo_args"));
        wire.writeFieldBegin(new TField("message", TType.STRING, (short) 1));
        wire.writeString(value);
        wire.writeFieldEnd();
        wire.writeFieldStop();
        wire.writeStructEnd();
        wire.writeMessageEnd();
        wire.getTransport().flush();
        TMessage reply = wire.readMessageBegin();
        assertEquals(seqid, reply.seqid);
        assertEquals(name.substring(name.indexOf(':') + 1), reply.name);
        if (reply.type == TMessageType.EXCEPTION) {
            TApplicationException error = TApplicationException.readFrom(wire);
            wire.readMessageEnd();
            throw error;
        }
        assertEquals(TMessageType.REPLY, reply.type);
        wire.readStructBegin();
        TField success = wire.readFieldBegin();
        assertEquals(0, success.id);
        assertEquals(TType.STRING, success.type);
        String returned = wire.readString();
        wire.readFieldEnd();
        assertEquals(TType.STOP, wire.readFieldBegin().type);
        wire.readStructEnd();
        wire.readMessageEnd();
        return returned;
    }

    public interface PublicEcho {
        EchoResp echo(EchoReq request);
    }

    @Lazy
    @RpcService(interfaceClass = PublicEcho.class)
    public static class PublicProvider implements PublicEcho {
        int calls;
        public EchoResp echo(EchoReq request) {
            calls++;
            return EchoResp.newBuilder().setMessage("public-" + request.getMessage()).build();
        }
    }

    @Test
    public void configuredServicesPublishAndEnforceTheirOwnProtocols() throws Exception {
        Map<String, Object> ports = new LinkedHashMap<>();
        ports.put("native", 0);
        ports.put("grpc-standard", 0);
        String publicKey = ServiceKeyUtil.build("default", PublicEcho.class.getName(), "1.0.0");
        Map<String, Object> rules = new LinkedHashMap<>();
        rules.put("rpc.provider.services[0].service-key", KEY);
        rules.put("rpc.provider.services[0].protocols[0]", "native");
        rules.put("rpc.provider.services[1].service-key", publicKey);
        rules.put("rpc.provider.services[1].protocols[0]", "grpc-standard");
        rules.put("rpc.provider.services[1].contracts.grpc-standard.schema", "com.meepio.demo.api.EchoProto");
        rules.put("rpc.provider.services[1].contracts.grpc-standard.service", "EchoService");

        try (AnnotationConfigApplicationContext ctx = context(ports, 1, rules, Echo.class, PublicProvider.class, Consumer.class)) {
            Registry registry = ctx.getBean(Registry.class);
            assertEquals(1, registry.list(KEY).size());
            InstanceInfo nativePeer = registry.list(KEY).get(0);
            assertEquals("native", nativePeer.getTransportType());
            assertEquals(1, registry.list(publicKey).size());
            InstanceInfo grpcPeer = registry.list(publicKey).get(0);
            assertEquals("grpc-standard", grpcPeer.getTransportType());
            EchoReq request = EchoReq.newBuilder().setMessage("test").build();
            assertEquals("test", ctx.getBean(Consumer.class).echo.echo(request).getMessage());
            ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", grpcPeer.getPort()).usePlaintext().build();
            try {
                assertEquals("public-test", call(channel, request).getMessage());
            } finally {
                channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }

            RpcRequest direct = new RpcRequest();
            direct.setServiceKey(publicKey);
            direct.setMethodName("echo");
            direct.setArguments(new Object[]{request});
            ExecutionException failure = assertThrows(ExecutionException.class, () -> ctx.getBean(RpcClient.class)
                    .invoke(nativePeer, direct, new InvocationContext(), 3000).get(4, TimeUnit.SECONDS));
            assertEquals(RpcErrorCode.BAD_REQUEST, ((RpcException) failure.getCause()).getCode());
            assertEquals(1, ctx.getBean(PublicProvider.class).calls);
        }
    }

    @Test
    public void exampleProfilesExposeOnlySelectedProtocols() {
        String hello = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
        for (String profiles : Arrays.asList("provider", "provider,multiprotocol")) {
            try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(ProviderApplication.class)
                    .run("--spring.profiles.active=" + profiles, "--DEMO_PROVIDER_PORT=0",
                            "--DEMO_GRPC_PORT=0", "--DEMO_THRIFT_PORT=0")) {
                RegistryDiscovery discovery = ctx.getBean(RegistryDiscovery.class);
                assertEquals(1, discovery.listInstances(hello).size());
                assertEquals(1, discovery.listInstances(hello, "native").size());
                assertEquals(1, discovery.listInstances(KEY, "native").size());
                int expected = profiles.equals("provider") ? 0 : 1;
                assertEquals(expected, discovery.listInstances(KEY, "grpc-standard").size());
                assertEquals(expected, discovery.listInstances(KEY, "thrift").size());
            }
        }
    }

    @Test
    public void configuredServicesRejectInvalidRulesAtStartup() {
        Map<String, Object> ports = Collections.singletonMap("grpc-standard", 0);
        Map<String, Object> rule = new LinkedHashMap<>();
        rule.put("rpc.provider.services[0].service-key", KEY);
        rule.put("rpc.provider.services[0].protocols[0]", "native");
        assertThrows(BeansException.class, () -> context(ports, 1, rule, Echo.class));

        rule.put("rpc.provider.services[0].protocols[0]", "grpc-standard");
        rule.put("rpc.provider.services[0].contracts.grpc-standard.schema", "missing.Descriptor");
        assertThrows(BeansException.class, () -> context(ports, 1, rule, Echo.class));

        rule.remove("rpc.provider.services[0].contracts.grpc-standard.schema");
        rule.put("rpc.provider.services[0].service-key", ServiceKeyUtil.build("default", PublicEcho.class.getName(), "1.0.0"));
        assertThrows(BeansException.class, () -> context(ports, 1, rule, PublicProvider.class));
        assertThrows(RuntimeException.class, () -> context(ports, 1, rule, Echo.class));
    }

    @Test
    public void standardGrpcOnly() throws Exception {
        try (AnnotationConfigApplicationContext ctx = context(Collections.singletonMap("grpc-standard", 0), Echo.class)) {
            List<InstanceInfo> instances = ctx.getBean(Registry.class).list(KEY);
            assertEquals(1, instances.size());
            assertEquals("grpc-standard", instances.get(0).getTransportType());
            ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", instances.get(0).getPort()).usePlaintext().build();
            try {
                assertEquals("one", call(channel, EchoReq.newBuilder().setMessage("one").build()).getMessage());
            } finally {
                channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    public void nativeOnly() {
        try (AnnotationConfigApplicationContext ctx = context(Collections.singletonMap("native", 0), Echo.class)) {
            List<InstanceInfo> instances = ctx.getBean(Registry.class).list(KEY);
            assertEquals(1, instances.size());
            assertEquals("native", instances.get(0).getTransportType());
        }
    }

    @Test
    public void rejectsMissingAdapterAndPortCollision() {
        assertThrows(BeansException.class, () -> context(Collections.singletonMap("dubbo", 0), Echo.class));
        Map<String, Object> ports = new HashMap<>();
        ports.put("native", 19001);
        ports.put("grpc-standard", 19001);
        assertThrows(BeansException.class, () -> context(ports, Echo.class));
    }

    @Test
    public void releasesEarlierListenerIfAnotherPortIsOccupied() throws Exception {
        try (ServerSocket occupied = new ServerSocket(0)) {
            int firstPort;
            try (ServerSocket free = new ServerSocket(0)) { firstPort = free.getLocalPort(); }
            Map<String, Object> ports = new LinkedHashMap<>();
            ports.put("native", firstPort);
            ports.put("grpc-standard", occupied.getLocalPort());
            assertThrows(BeansException.class, () -> context(ports, Echo.class));
            try (ServerSocket rebound = new ServerSocket(firstPort)) {
                assertEquals(firstPort, rebound.getLocalPort());
            }
        }
    }

    @Test
    public void failsWhenNoServiceHasTheConfiguredContract() {
        assertThrows(BeansException.class,
                () -> context(Collections.singletonMap("grpc-standard", 0), HelloServiceImpl.class));
    }
}
