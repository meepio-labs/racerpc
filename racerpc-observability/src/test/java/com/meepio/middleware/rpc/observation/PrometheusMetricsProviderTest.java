package com.meepio.middleware.rpc.observation;

import io.prometheus.client.CollectorRegistry;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.OutputStreamWriter;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * PrometheusMetricsProvider 单测：验证指标命名 / 标签 / 文本格式跨语言一致。
 * 用独立 CollectorRegistry 隔离，避免污染 defaultRegistry。
 */
public class PrometheusMetricsProviderTest {

    private String scrape(CollectorRegistry reg) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (OutputStreamWriter writer = new OutputStreamWriter(out, "UTF-8")) {
            io.prometheus.client.exporter.common.TextFormat.write004(writer, reg.metricFamilySamples());
        }
        return out.toString("UTF-8");
    }

    @Test
    public void serverClientCountersAndHistograms() throws Exception {
        CollectorRegistry reg = new CollectorRegistry();
        PrometheusMetricsProvider p = new PrometheusMetricsProvider(reg);

        Map<String, String> serverTags = new HashMap<String, String>();
        serverTags.put("service", "svc.A");
        serverTags.put("method", "echo");
        serverTags.put("result", "success");
        p.incrementCounter("rpc_server_requests_total", serverTags);
        p.recordHistogram("rpc_server_duration_seconds", 5_000_000L, twoTags("service", "svc.A", "method", "echo"));

        Map<String, String> clientTags = new HashMap<String, String>();
        clientTags.put("service", "svc.A");
        clientTags.put("method", "echo");
        clientTags.put("result", "error");
        p.incrementCounter("rpc_client_requests_total", clientTags);

        String text = scrape(reg);
        assertTrue("expect rpc_server_requests_total success",
                text.contains("rpc_server_requests_total{") && text.contains("result=\"success\"") && text.contains(" 1.0\n"));
        assertTrue("expect rpc_client_requests_total error",
                text.contains("rpc_client_requests_total{") && text.contains("result=\"error\""));
        assertTrue("expect rpc_server_duration bucket le=0.005",
                text.contains("rpc_server_duration_seconds_bucket{") && text.contains("le=\"0.005\"") && text.contains("svc.A") && text.contains("echo"));
    }

    @Test
    public void governanceRatelimitAndCircuit() throws Exception {
        CollectorRegistry reg = new CollectorRegistry();
        PrometheusMetricsProvider p = new PrometheusMetricsProvider(reg);

        p.incrementCounter("rpc_governance_ratelimit_total", twoTags("service", "svc.B", "result", "limit"));
        p.incrementCounter("rpc_governance_ratelimit_total", twoTags("service", "svc.B", "result", "allow"));
        p.setGauge("rpc_governance_circuit_state", 1.0, twoTags("service", "svc.B", "state", "open"));

        String text = scrape(reg);
        assertTrue("ratelimit limit", text.contains("rpc_governance_ratelimit_total{") && text.contains("result=\"limit\""));
        assertTrue("ratelimit allow", text.contains("result=\"allow\""));
        assertTrue("circuit open gauge", text.contains("rpc_governance_circuit_state{") && text.contains("state=\"open\"") && text.contains(" 1.0\n"));
    }

    @Test
    public void dynamicMetricsCanBeUpdatedAndRejectConflictingLabelShapesSafely() {
        CollectorRegistry reg = new CollectorRegistry();
        PrometheusMetricsProvider p = new PrometheusMetricsProvider(reg);

        Map<String, String> first = new LinkedHashMap<String, String>();
        first.put("zone", "dc1");
        first.put("method", "echo");
        Map<String, String> reversed = new LinkedHashMap<String, String>();
        reversed.put("method", "echo");
        reversed.put("zone", "dc1");

        p.incrementCounter("rpc_custom_total", first);
        p.incrementCounter("rpc_custom_total", reversed);
        p.recordHistogram("rpc_custom_duration_seconds", 2_000_000L, first);
        p.recordHistogram("rpc_custom_duration_seconds", 3_000_000L, reversed);
        p.setGauge("rpc_custom_state", 7.0, first);
        p.setGauge("rpc_custom_state", 9.0, reversed);

        // 同名指标使用不同标签集时必须被安全丢弃，不能影响已注册指标或抛出到调用方。
        p.incrementCounter("rpc_custom_total", Collections.singletonMap("other", "label"));

        assertEquals(2.0, reg.getSampleValue("rpc_custom_total",
                new String[]{"method", "zone"}, new String[]{"echo", "dc1"}), 0.0);
        assertEquals(2.0, reg.getSampleValue("rpc_custom_duration_seconds_count",
                new String[]{"method", "zone"}, new String[]{"echo", "dc1"}), 0.0);
        assertEquals(9.0, reg.getSampleValue("rpc_custom_state",
                new String[]{"method", "zone"}, new String[]{"echo", "dc1"}), 0.0);
    }

    private static Map<String, String> twoTags(String k1, String v1, String k2, String v2) {
        Map<String, String> m = new HashMap<String, String>();
        m.put(k1, v1);
        m.put(k2, v2);
        return m;
    }
}
