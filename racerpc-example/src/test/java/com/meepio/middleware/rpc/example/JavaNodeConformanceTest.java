package com.meepio.middleware.rpc.example;

import com.meepio.demo.api.EchoProto;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.example.api.EchoService;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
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
 * Java↔Node 跨语言 conformance：双向 unary 互通。
 * <p>
 * 复用 EchoProto（与 JavaGoConformanceTest 同一份 proto），Node 侧用 racerpc-node/cmd/conformance.js。
 * 前置：racerpc-node 已 npm install protobufjs，node 可执行，conformance.js 路径见 CONFORMANCE_SCRIPT。
 */
public class JavaNodeConformanceTest {

    private static final String NODE_BIN = "node";
    private static final String CONFORMANCE_SCRIPT = ConformancePaths.nodeConformanceScript();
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
    public void testNodeConsumerCallsJavaProvider() throws Exception {
        assumeNodeReady();

        int port = 18995;
        SerializerFactory sf = new SerializerFactory();
        sf.setDefaultType(SerializeType.PROTOBUF);
        NativeTransportFactory tf = new NativeTransportFactory();
        RpcServer server = new RpcServer(tf.createServer(port), sf, new DefaultContextMapper());
        server.setSendBackHook(new NativeResponseWriter());
        server.export(SERVICE_KEY, EchoService.class, new JavaGoConformanceTest.EchoServiceImpl());
        server.start(port);
        try {
            Process p = new ProcessBuilder(NODE_BIN, CONFORMANCE_SCRIPT,
                    "-mode=client", "-addr=127.0.0.1:" + port, "-message=hello-from-java-node")
                    .redirectErrorStream(true).start();
            BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
            boolean finished = p.waitFor(20, TimeUnit.SECONDS);
            assertTrue("node client process timed out", finished);
            String line = br.readLine();
            assertNotNull("no output from node client", line);
            assertEquals("OK hello-from-java-node|java-server", line.trim());
            assertEquals(0, p.exitValue());
        } finally {
            server.getTransportServer().shutdownGracefully();
        }
    }

    @Test
    public void testJavaConsumerCallsNodeProvider() throws Exception {
        assumeNodeReady();

        int port = 18996;
        Process p = new ProcessBuilder(NODE_BIN, CONFORMANCE_SCRIPT,
                "-mode=server", "-port=" + port).redirectErrorStream(true).start();
        BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()));
        String ready = br.readLine();
        assertNotNull("no READY from node server", ready);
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
            req.setArguments(new Object[]{EchoProto.EchoReq.newBuilder().setMessage("hello-from-go-node").build()});

            Object result = client.invoke(instance, req, new InvocationContext(), 5000).get(5, TimeUnit.SECONDS);
            assertNotNull(result);
            assertTrue("result should be EchoResp, got " + result.getClass(),
                    result instanceof EchoProto.EchoResp);
            EchoProto.EchoResp resp = (EchoProto.EchoResp) result;
            assertEquals("hello-from-go-node", resp.getMessage());
            assertEquals("node-server", resp.getFrom());
            client.close();
        } finally {
            p.destroy();
            p.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private void assumeNodeReady() {
        File script = new File(CONFORMANCE_SCRIPT);
        if (!script.exists()) {
            throw new org.junit.AssumptionViolatedException(
                    "conformance.js not found at " + CONFORMANCE_SCRIPT);
        }
        // node_modules/protobufjs 在 racerpc-node 根目录
        File rpcNodeRoot = ConformancePaths.nodeRoot();
        if (!new File(rpcNodeRoot, "node_modules/protobufjs").exists()) {
            throw new org.junit.AssumptionViolatedException(
                    "protobufjs not installed in " + rpcNodeRoot
                            + ". Setup: cd racerpc-node && npm install protobufjs");
        }
    }
}
