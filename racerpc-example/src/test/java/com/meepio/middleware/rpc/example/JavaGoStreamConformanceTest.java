package com.meepio.middleware.rpc.example;

import com.meepio.demo.api.EchoProto;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.StreamSender;
import com.meepio.middleware.rpc.core.StreamService;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Java↔Go 跨语言 server-streaming conformance。
 * <p>
 * Java provider 注册 StreamService（推 3 条 EchoResp），Go consumer 用 conformance -stream 消费。
 * 验证 STREAM_OPEN/DATA/CLOSE 跨语言链路：Go 发 STREAM_OPEN → Java 解 wire RpcRequest →
 * StreamService.handle 推 STREAM_DATA（裸 protobuf 字节）→ Go 收并还原 → STREAM_CLOSE。
 */
public class JavaGoStreamConformanceTest {

    private static final String CONFORMANCE_BIN = ConformancePaths.goConformanceBin();
    private static final String SERVICE_KEY = "default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0";

    @Before
    public void registerTypes() {
        TypeRegistry.register("demo.EchoReq", EchoProto.EchoReq.class);
        TypeRegistry.register("demo.EchoResp", EchoProto.EchoResp.class);
    }

    @After
    public void clearTypes() {
        TypeRegistry.clear();
    }

    @Test
    public void testGoConsumerCallsJavaStreamProvider() throws Exception {
        assumeBinaryExists();

        int port = TestPorts.free();
        SerializerFactory sf = new SerializerFactory();
        sf.setDefaultType(SerializeType.PROTOBUF);
        NativeTransportFactory tf = new NativeTransportFactory();
        RpcServer server = new RpcServer(tf.createServer(port), sf, new DefaultContextMapper());
        server.setSendBackHook(new NativeResponseWriter());
        server.exportStream(SERVICE_KEY, new StreamService<EchoProto.EchoReq, EchoProto.EchoResp>() {
            @Override
            public void handle(EchoProto.EchoReq request, StreamSender sender) throws Exception {
                for (int i = 1; i <= 3; i++) {
                    sender.send(EchoProto.EchoResp.newBuilder()
                            .setMessage(request.getMessage() + "-" + i)
                            .setFrom("java-stream")
                            .build());
                }
                sender.close();
            }
        });
        server.start(port);
        try {
            Process p = new ProcessBuilder(CONFORMANCE_BIN,
                    "-mode=client", "-stream=true", "-addr=127.0.0.1:" + port, "-message=hi")
                    .redirectErrorStream(true).start();
            BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
            boolean finished = p.waitFor(20, TimeUnit.SECONDS);
            assertTrue("go stream client timed out", finished);
            String line = br.readLine();
            assertNotNull("no output from go stream client", line);
            // OKSTREAM <count>|<last>
            assertEquals("OKSTREAM 3|hi-3", line.trim());
            assertEquals(0, p.exitValue());
        } finally {
            server.getTransportServer().shutdownGracefully();
        }
    }

    private void assumeBinaryExists() {
        if (!new File(CONFORMANCE_BIN).exists()) {
            throw new org.junit.AssumptionViolatedException(
                    "Go conformance binary not found at " + CONFORMANCE_BIN
                            + ". Build: cd racerpc-go && mkdir -p build && go build -o " + CONFORMANCE_BIN + " ./cmd/conformance");
        }
    }
}
