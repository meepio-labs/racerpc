package com.meepio.middleware.rpc.example;

import com.meepio.demo.api.EchoProto;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.example.api.EchoService;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.protocol.CompressionConfig;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Java↔Go 跨语言 conformance：双向 unary 互通。
 * <p>
 * 测试1：Go consumer 调 Java provider（Java 端起 RpcServer + EchoService，PROTOBUF 模式，
 *   启动 Go conformance 二进制作 client 调用）。
 * 测试2：Java consumer 调 Go provider（启动 Go conformance 作 server，Java 端 RpcClient 直连调用）。
 * <p>
 * 前置：Go conformance 二进制需先构建（racerpc-go/cmd/conformance），路径见 CONFORMANCE_BIN。
 * 若二进制不存在，测试以假定失败并说明，而非静默跳过。
 */
public class JavaGoConformanceTest {

    private static final String CONFORMANCE_BIN = ConformancePaths.goConformanceBin();
    private static final String SERVICE_KEY = "default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0";

    @Before
    public void registerTypes() {
        // wire 信封按 proto 全限定名还原参数/返回值；Go 侧 echo.proto package=demo，故全名 demo.EchoReq/demo.EchoResp
        TypeRegistry.register("demo.EchoReq", EchoProto.EchoReq.class);
        TypeRegistry.register("demo.EchoResp", EchoProto.EchoResp.class);
    }

    @After
    public void clearTypes() {
        TypeRegistry.clear();
    }

    @Test
    public void testGoConsumerCallsJavaProvider() throws Exception {
        assumeBinaryExists();

        int port = 18990;
        SerializerFactory sf = new SerializerFactory();
        sf.setDefaultType(SerializeType.PROTOBUF);
        NativeTransportFactory tf = new NativeTransportFactory();
        RpcServer server = new RpcServer(tf.createServer(port), sf, new DefaultContextMapper());
        server.setSendBackHook(new NativeResponseWriter());
        server.export(SERVICE_KEY, EchoService.class, new EchoServiceImpl());
        server.start(port);
        try {
            // 启动 Go consumer 进程，调 Java provider
            Process p = new ProcessBuilder(CONFORMANCE_BIN,
                    "-mode=client", "-addr=127.0.0.1:" + port, "-message=hello-from-java")
                    .redirectErrorStream(true).start();
            BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
            boolean finished = p.waitFor(15, TimeUnit.SECONDS);
            assertTrue("go client process timed out", finished);
            String line = br.readLine();
            assertNotNull("no output from go client", line);
            assertEquals("OK hello-from-java|java-server", line.trim());
            assertEquals(0, p.exitValue());
        } finally {
            server.getTransportServer().shutdownGracefully();
        }
    }

    @Test
    public void testJavaConsumerCallsGoProvider() throws Exception {
        assumeBinaryExists();

        int port = 18991;
        // 启动 Go provider（固定端口）
        Process p = new ProcessBuilder(CONFORMANCE_BIN, "-mode=server", "-port=" + port)
                .redirectErrorStream(true).start();
        BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
        String ready = br.readLine();
        assertNotNull("no READY from go server", ready);
        assertTrue("expected READY, got: " + ready, ready.startsWith("READY "));
        try {
            SerializerFactory sf = new SerializerFactory();
            sf.setDefaultType(SerializeType.PROTOBUF);
            NativeTransportFactory tf = new NativeTransportFactory();
            RpcClient client = new RpcClient(tf, sf, new DefaultContextMapper(), SerializeType.PROTOBUF);

            InstanceInfo instance = new InstanceInfo()
                    .setHost("127.0.0.1")
                    .setPort(port)
                    .setTransportType("native")
                    .setWeight(1);

            RpcRequest req = new RpcRequest();
            req.setServiceKey(SERVICE_KEY);
            req.setMethodName("echo");
            req.setParameterTypeNames(new String[]{"demo.EchoReq"});
            req.setArguments(new Object[]{EchoProto.EchoReq.newBuilder().setMessage("hello-from-go").build()});

            Object result = client.invoke(instance, req, new InvocationContext(), 5000).get(5, TimeUnit.SECONDS);
            assertNotNull(result);
            assertTrue("result should be EchoResp, got " + result.getClass(),
                    result instanceof EchoProto.EchoResp);
            EchoProto.EchoResp resp = (EchoProto.EchoResp) result;
            assertEquals("hello-from-go", resp.getMessage());
            assertEquals("go-server", resp.getFrom());
            client.close();
        } finally {
            p.destroy();
            p.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private void assumeBinaryExists() {
        if (!new java.io.File(CONFORMANCE_BIN).exists()) {
            throw new org.junit.AssumptionViolatedException(
                    "Go conformance binary not found at " + CONFORMANCE_BIN
                            + ". Build it: cd racerpc-go && mkdir -p build && go build -o " + CONFORMANCE_BIN + " ./cmd/conformance");
        }
    }

    /**
     * gzip 双向互通（Go consumer → Java provider）：两端都开启压缩，请求与响应正文均走 gzip。
     * 正文取 3KB 以上以超过压缩阈值，确保真的产生压缩字节而不是回退明文。
     */
    @Test
    public void testGoConsumerGzipToJavaProvider() throws Exception {
        assumeBinaryExists();

        int port = 18993;
        SerializerFactory sf = new SerializerFactory();
        sf.setDefaultType(SerializeType.PROTOBUF);
        NativeTransportFactory tf = new NativeTransportFactory().withCompression(CompressionConfig.gzip(0));
        RpcServer server = new RpcServer(tf.createServer(port), sf, new DefaultContextMapper());
        server.setSendBackHook(new NativeResponseWriter());
        server.export(SERVICE_KEY, EchoService.class, new EchoServiceImpl());
        server.start(port);
        String message = repeat("gzip-client-", 400);
        try {
            Process p = new ProcessBuilder(CONFORMANCE_BIN,
                    "-mode=client", "-addr=127.0.0.1:" + port, "-message=" + message, "-compress=gzip")
                    .redirectErrorStream(true).start();
            BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
            assertTrue("go client process timed out", p.waitFor(15, TimeUnit.SECONDS));
            String line = br.readLine();
            assertNotNull("no output from go client", line);
            assertEquals("OK " + message + "|java-server", line.trim());
            assertEquals(0, p.exitValue());
        } finally {
            server.getTransportServer().shutdownGracefully();
        }
    }

    /** gzip 双向互通（Java consumer → Go provider）：Java 请求压缩，Go 响应压缩。 */
    @Test
    public void testJavaConsumerGzipToGoProvider() throws Exception {
        assumeBinaryExists();

        int port = 18994;
        Process p = new ProcessBuilder(CONFORMANCE_BIN, "-mode=server", "-port=" + port, "-compress=gzip")
                .redirectErrorStream(true).start();
        BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
        String ready = br.readLine();
        assertNotNull("no READY from go server", ready);
        assertTrue("expected READY, got: " + ready, ready.startsWith("READY "));
        try {
            SerializerFactory sf = new SerializerFactory();
            sf.setDefaultType(SerializeType.PROTOBUF);
            NativeTransportFactory tf = new NativeTransportFactory().withCompression(CompressionConfig.gzip(0));
            RpcClient client = new RpcClient(tf, sf, new DefaultContextMapper(), SerializeType.PROTOBUF);

            InstanceInfo instance = new InstanceInfo()
                    .setHost("127.0.0.1")
                    .setPort(port)
                    .setTransportType("native")
                    .setWeight(1);
            String message = repeat("gzip-java-", 400);
            RpcRequest req = new RpcRequest();
            req.setServiceKey(SERVICE_KEY);
            req.setMethodName("echo");
            req.setParameterTypeNames(new String[]{"demo.EchoReq"});
            req.setArguments(new Object[]{EchoProto.EchoReq.newBuilder().setMessage(message).build()});

            Object result = client.invoke(instance, req, new InvocationContext(), 5000).get(5, TimeUnit.SECONDS);
            assertTrue("result should be EchoResp, got " + result.getClass(),
                    result instanceof EchoProto.EchoResp);
            EchoProto.EchoResp resp = (EchoProto.EchoResp) result;
            assertEquals(message, resp.getMessage());
            assertEquals("go-server", resp.getFrom());
            client.close();
        } finally {
            p.destroy();
            p.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private static String repeat(String value, int times) {
        StringBuilder sb = new StringBuilder(value.length() * times);
        for (int i = 0; i < times; i++) {
            sb.append(value);
        }
        return sb.toString();
    }

    /**
     * Go consumer 通过 ctx 透传 traceId/tenantId/grayTag 与自定义 metadata，
     * Java provider 的 InvocationContext 必须能读到同样的值。
     */
    @Test
    public void testGoCallContextReachesJavaProvider() throws Exception {
        assumeBinaryExists();

        int port = 18992;
        SerializerFactory sf = new SerializerFactory();
        sf.setDefaultType(SerializeType.PROTOBUF);
        NativeTransportFactory tf = new NativeTransportFactory();
        RpcServer server = new RpcServer(tf.createServer(port), sf, new DefaultContextMapper());
        server.setSendBackHook(new NativeResponseWriter());
        CapturingEchoServiceImpl impl = new CapturingEchoServiceImpl();
        server.export(SERVICE_KEY, EchoService.class, impl);
        server.start(port);
        try {
            Process p = new ProcessBuilder(CONFORMANCE_BIN,
                    "-mode=client", "-addr=127.0.0.1:" + port, "-message=ctx", "-trace=cross-trace")
                    .redirectErrorStream(true).start();
            BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
            boolean finished = p.waitFor(15, TimeUnit.SECONDS);
            assertTrue("go client process timed out", finished);
            String line = br.readLine();
            assertNotNull("no output from go client", line);
            assertEquals("OK ctx|java-server", line.trim());

            assertEquals("cross-trace", impl.traceId.get());
            assertEquals("cross-span", impl.spanId.get());
            assertEquals("gray-ci", impl.grayTag.get());
            assertEquals("tenant-ci", impl.tenantId.get());
            assertEquals("ci-channel", impl.bizChannel.get());
        } finally {
            server.getTransportServer().shutdownGracefully();
        }
    }

    /** 把 handler 里读到的 InvocationContext 字段留下来，供测试断言。 */
    static class CapturingEchoServiceImpl implements EchoService {
        final AtomicReference<String> traceId = new AtomicReference<String>();
        final AtomicReference<String> spanId = new AtomicReference<String>();
        final AtomicReference<String> grayTag = new AtomicReference<String>();
        final AtomicReference<String> tenantId = new AtomicReference<String>();
        final AtomicReference<String> bizChannel = new AtomicReference<String>();

        @Override
        public EchoProto.EchoResp echo(EchoProto.EchoReq request) {
            InvocationContext ctx = InvocationContext.current();
            traceId.set(ctx.getTraceId());
            spanId.set(ctx.getSpanId());
            grayTag.set(ctx.getGrayTag());
            tenantId.set(ctx.getTenantId());
            bizChannel.set(ctx.getExt().get("bizChannel"));
            return EchoProto.EchoResp.newBuilder()
                    .setMessage(request.getMessage())
                    .setFrom("java-server")
                    .build();
        }
    }

    static class EchoServiceImpl implements EchoService {
        @Override
        public EchoProto.EchoResp echo(EchoProto.EchoReq request) {
            return EchoProto.EchoResp.newBuilder()
                    .setMessage(request.getMessage())
                    .setFrom("java-server")
                    .build();
        }
    }
}
