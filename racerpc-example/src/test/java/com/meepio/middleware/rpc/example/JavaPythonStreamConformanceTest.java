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
 * Java↔Python 跨语言 server-streaming conformance。
 * <p>
 * Java provider 注册 StreamService（推 3 条 EchoResp），Python consumer 用
 * conformance.py -mode=client -stream=true 消费。验证 Python client 的
 * STREAM_OPEN/DATA/CLOSE 帧链路与 Java provider 互通，对齐 JavaGoStreamConformanceTest。
 */
public class JavaPythonStreamConformanceTest {

    private static final String PYTHON_BIN = ConformancePaths.pythonBin();
    private static final String CONFORMANCE_SCRIPT = ConformancePaths.pythonConformanceScript();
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
    public void testPythonConsumerCallsJavaStreamProvider() throws Exception {
        assumePythonReady();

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
            Process p = new ProcessBuilder(PYTHON_BIN, CONFORMANCE_SCRIPT,
                    "-mode=client", "-stream=true",
                    "-addr=127.0.0.1:" + port, "-message=hi")
                    .redirectErrorStream(true).start();
            BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
            boolean finished = p.waitFor(20, TimeUnit.SECONDS);
            assertTrue("python stream client timed out", finished);
            String line = br.readLine();
            assertNotNull("no output from python stream client", line);
            // OKSTREAM <count>|<last>
            assertEquals("OKSTREAM 3|hi-3", line.trim());
            assertEquals(0, p.exitValue());
        } finally {
            server.getTransportServer().shutdownGracefully();
        }
    }

    private void assumePythonReady() {
        if (!new File(PYTHON_BIN).exists()) {
            throw new org.junit.AssumptionViolatedException(
                    "python venv not found at " + PYTHON_BIN
                            + ". Setup: cd racerpc-python && python3 -m venv .venv && .venv/bin/pip install protobuf");
        }
        if (!new File(CONFORMANCE_SCRIPT).exists()) {
            throw new org.junit.AssumptionViolatedException(
                    "conformance.py not found at " + CONFORMANCE_SCRIPT);
        }
    }
}
