package com.meepio.middleware.rpc.example;

import com.meepio.demo.api.EchoProto;
import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.observation.MetricsRegistry;
import com.meepio.middleware.rpc.observation.PrometheusMetricsProvider;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import io.prometheus.client.exporter.HTTPServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertTrue;

/**
 * Java 端 Prometheus 指标 e2e：注入 PrometheusMetricsProvider → 起带指标的 RpcServer →
 * 调用若干次 → 抓取 /metrics → 断言四端一致的指标名与标签都出现。
 * <p>
 * 与 Go/Python/Node 各自的 metrics 单测共同保证四端指标面一致。
 */
public class MetricsConformanceTest {

    private static final String SERVICE_KEY = "default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0";

    @Before
    public void registerTypes() {
        TypeRegistry.register("demo.EchoReq", EchoProto.EchoReq.class);
        TypeRegistry.register("demo.EchoResp", EchoProto.EchoResp.class);
    }

    @After
    public void clearTypes() {
        TypeRegistry.clear();
        MetricsRegistry.set(null); // 恢复 noop，避免污染后续测试
    }

    @Test
    public void javaProviderExposesCanonicalMetrics() throws Exception {
        PrometheusMetricsProvider prom = new PrometheusMetricsProvider(new io.prometheus.client.CollectorRegistry());
        MetricsRegistry.set(prom);
        HTTPServer http = prom.startHttpServer(0);

        int rpcPort = 19010;
        SerializerFactory sf = new SerializerFactory();
        sf.setDefaultType(SerializeType.PROTOBUF);
        NativeTransportFactory tf = new NativeTransportFactory();
        RpcServer server = new RpcServer(tf.createServer(rpcPort), sf, new DefaultContextMapper());
        server.setSendBackHook(new NativeResponseWriter());
        server.setMetricsProvider(prom);
        server.export(SERVICE_KEY, com.meepio.middleware.rpc.example.api.EchoService.class,
                new JavaGoConformanceTest.EchoServiceImpl());
        server.start(rpcPort);

        RpcClient client = new RpcClient(tf, sf, new DefaultContextMapper(), SerializeType.PROTOBUF);
        client.setMetricsProvider(prom);
        try {
            InstanceInfo instance = new InstanceInfo()
                    .setHost("127.0.0.1").setPort(rpcPort)
                    .setTransportType("native").setWeight(1);
            for (int i = 0; i < 3; i++) {
                RpcRequest req = new RpcRequest();
                req.setServiceKey(SERVICE_KEY);
                req.setMethodName("echo");
                req.setParameterTypeNames(new String[]{"demo.EchoReq"});
                req.setArguments(new Object[]{EchoProto.EchoReq.newBuilder().setMessage("m-" + i).build()});
                Object r = client.invoke(instance, req, new InvocationContext(), 5000).get(5, TimeUnit.SECONDS);
                assertTrue(r instanceof EchoProto.EchoResp);
            }
        } finally {
            client.close();
            server.getTransportServer().shutdownGracefully();
        }

        // 抓取 /metrics（HTTPServer 启动时端口由 OS 分配，从 server 取）
        int metricsPort = http.getPort();
        String body = scrape(metricsPort);
        http.stop();

        // 四端一致的指标名
        assertTrue("rpc_server_requests_total missing\n" + body,
                body.contains("rpc_server_requests_total{"));
        assertTrue("rpc_server_duration_seconds missing\n" + body,
                body.contains("rpc_server_duration_seconds_bucket{"));
        assertTrue("rpc_server_inflight missing\n" + body,
                body.contains("rpc_server_inflight "));
        assertTrue("rpc_client_requests_total missing\n" + body,
                body.contains("rpc_client_requests_total{"));
        assertTrue("rpc_client_duration_seconds missing\n" + body,
                body.contains("rpc_client_duration_seconds_bucket{"));
        assertTrue("method in-flight missing", body.contains("rpc_server_method_inflight{"));
        assertTrue("queue histogram missing", body.contains("rpc_server_queue_wait_seconds_bucket{"));
        // 标签值
        assertTrue("result=success missing\n" + body, body.contains("result=\"success\""));
        assertTrue("service label missing\n" + body, body.contains("service=\"" + SERVICE_KEY + "\""));
    }

    private String scrape(int port) throws Exception {
        URL url = new URL("http://127.0.0.1:" + port + "/metrics");
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setConnectTimeout(3000);
        conn.setReadTimeout(3000);
        BufferedReader br = new BufferedReader(new InputStreamReader(conn.getInputStream()));
        StringBuilder sb = new StringBuilder();
        String line;
        while ((line = br.readLine()) != null) {
            sb.append(line).append('\n');
        }
        br.close();
        return sb.toString();
    }
}
