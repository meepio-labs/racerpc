package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import com.meepio.middleware.rpc.observation.PrometheusMetricsProvider;
import io.prometheus.client.exporter.HTTPServer;
import org.junit.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.*;

public class MetricsStarterTest {
    @Test
    public void exporterIsOptInAndUsesTheConfiguredRegistry() throws Exception {
        try (AnnotationConfigApplicationContext disabled = context(false)) {
            assertTrue(disabled.getBeansOfType(HTTPServer.class).isEmpty());
        }
        try (AnnotationConfigApplicationContext enabled = context(true)) {
            PrometheusMetricsProvider metrics = enabled.getBean(PrometheusMetricsProvider.class);
            HTTPServer server = enabled.getBean(HTTPServer.class);
            metrics.setGauge("rpc_server_inflight", 7, Collections.emptyMap());
            try (java.io.InputStream stream = new java.net.URL("http://127.0.0.1:" + server.getPort() + "/metrics").openStream();
                 java.util.Scanner scanner = new java.util.Scanner(stream, "UTF-8").useDelimiter("\\A")) {
                assertTrue(scanner.next().contains("rpc_server_inflight 7.0"));
            }
        }
    }

    private AnnotationConfigApplicationContext context(boolean enabled) {
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        Map<String, Object> properties = new HashMap<>();
        properties.put("rpc.metrics.enabled", enabled);
        properties.put("rpc.metrics.port", 0);
        ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        ctx.register(RpcAutoConfiguration.class);
        ctx.refresh();
        return ctx;
    }
}
