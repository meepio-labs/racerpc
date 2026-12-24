package com.meepio.middleware.rpc.example;

import com.meepio.demo.api.EchoProto;
import com.meepio.middleware.rpc.core.BidiStreamReceiver;
import com.meepio.middleware.rpc.core.BidiStreamService;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.StreamSender;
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

/** Java Provider 与 Go Consumer 的 RACE bidi 跨语言互通测试。 */
public class JavaGoBidiConformanceTest {

    private static final String CONFORMANCE_BIN = ConformancePaths.goConformanceBin();
    private static final String SERVICE_KEY =
            "default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0";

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
    public void testGoConsumerUsesJavaBidiProvider() throws Exception {
        assumeBinaryExists();

        SerializerFactory serializers = new SerializerFactory();
        serializers.setDefaultType(SerializeType.PROTOBUF);
        NativeTransportFactory transports = new NativeTransportFactory();
        RpcServer server = new RpcServer(transports.createServer(0), serializers, new DefaultContextMapper());
        server.setSendBackHook(new NativeResponseWriter());
        server.exportBidiStream(SERVICE_KEY, "bidi",
                new BidiStreamService<EchoProto.EchoReq, EchoProto.EchoResp>() {
                    @Override
                    public EchoProto.EchoReq newClientMessage() {
                        return EchoProto.EchoReq.getDefaultInstance();
                    }

                    @Override
                    public void handle(BidiStreamReceiver<EchoProto.EchoReq> receiver,
                                       StreamSender sender) throws Exception {
                        EchoProto.EchoReq request;
                        while ((request = receiver.receive(5000L)) != null) {
                            sender.send(EchoProto.EchoResp.newBuilder()
                                    .setMessage(request.getMessage())
                                    .setFrom("java-bidi")
                                    .build());
                        }
                        sender.close();
                    }
                });
        server.start(0);
        int port = server.getTransportServer().boundPort();
        try {
            Process process = new ProcessBuilder(CONFORMANCE_BIN,
                    "-mode=client", "-bidi=true", "-addr=127.0.0.1:" + port, "-message=hi")
                    .redirectErrorStream(true).start();
            BufferedReader output = new BufferedReader(new InputStreamReader(process.getInputStream()));
            boolean finished = process.waitFor(20, TimeUnit.SECONDS);
            assertTrue("go bidi client timed out", finished);
            String line = output.readLine();
            assertNotNull("no output from go bidi client", line);
            assertEquals("OKBIDI 3|hi-1,hi-2,hi-3", line.trim());
            assertEquals(0, process.exitValue());
        } finally {
            server.shutdownGracefully();
        }
    }

    private void assumeBinaryExists() {
        if (!new File(CONFORMANCE_BIN).exists()) {
            throw new org.junit.AssumptionViolatedException(
                    "Go conformance binary not found at " + CONFORMANCE_BIN
                            + ". Build: cd racerpc-go && mkdir -p build && go build -o " + CONFORMANCE_BIN
                            + " ./cmd/conformance");
        }
    }
}
