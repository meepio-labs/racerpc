package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 就绪状态与 rpc_server_ready 指标：未绑定 → 就绪 → 摘流 → 不就绪。
 */
public class RpcServerReadinessTest {

    @Test
    public void readinessFollowsListenerAndDrainingState() {
        FakeTransport transport = new FakeTransport(19090);
        RecordingMetrics metrics = new RecordingMetrics();
        RpcServer server = new RpcServer(transport, new SerializerFactory(), new DefaultContextMapper());
        server.setMetricsProvider(metrics);

        Readiness beforeStart = server.readiness();
        assertFalse(beforeStart.isReady());
        assertFalse(beforeStart.isListening());
        assertEquals(-1, beforeStart.getBoundPort());
        assertEquals("listener-not-bound", beforeStart.getReason());

        server.start(19090);
        Readiness serving = server.readiness();
        assertTrue(serving.isReady());
        assertEquals("serving", serving.getReason());
        assertEquals(19090, serving.getBoundPort());
        assertEquals(1.0, metrics.readyGauge.get(), 0.0);

        server.markDraining();
        Readiness draining = server.readiness();
        assertFalse(draining.isReady());
        assertEquals("draining", draining.getReason());
        assertEquals(0.0, metrics.readyGauge.get(), 0.0);
    }

    private static final class RecordingMetrics implements MetricsProvider {
        private final AtomicReference<Double> readyGauge = new AtomicReference<>(Double.NaN);

        @Override
        public void incrementCounter(String name, Map<String, String> tags) {
        }

        @Override
        public void recordHistogram(String name, long value, Map<String, String> tags) {
        }

        @Override
        public void setGauge(String name, double value, Map<String, String> tags) {
            if ("rpc_server_ready".equals(name)) {
                readyGauge.set(value);
            }
        }

        @Override
        public String type() {
            return "test";
        }
    }

    private static final class FakeTransport implements TransportServer {
        private final int port;
        private volatile boolean active;

        FakeTransport(int port) {
            this.port = port;
        }

        @Override
        public void bind(int ignoredPort, Consumer<Frame> onFrame) {
            this.active = true;
        }

        @Override
        public void shutdownGracefully() {
            this.active = false;
        }

        @Override
        public int boundPort() {
            return port;
        }

        @Override
        public boolean isActive() {
            return active;
        }
    }
}
