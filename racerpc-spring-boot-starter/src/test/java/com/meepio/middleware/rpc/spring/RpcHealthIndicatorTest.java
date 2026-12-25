package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;

import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;

/**
 * 就绪探针语义：未启动视为正常（纯 Consumer），已绑定视为就绪，摘流后置为 OUT_OF_SERVICE。
 */
public class RpcHealthIndicatorTest {

    @Test
    public void consumerOnlyApplicationReportsUp() {
        RpcServer server = new RpcServer(new FakeTransport(0), new SerializerFactory(), new DefaultContextMapper());
        Health health = new RpcHealthIndicator(server).health();
        assertEquals(Status.UP, health.getStatus());
        assertEquals("no-provider", health.getDetails().get("state"));
    }

    @Test
    public void boundListenerReportsUpWithPort() {
        RpcServer server = newServer(18080);
        server.start(18080);
        Health health = new RpcHealthIndicator(server).health();
        assertEquals(Status.UP, health.getStatus());
        assertEquals(Integer.valueOf(18080), health.getDetails().get("port"));
        assertEquals("serving", health.getDetails().get("state"));
    }

    @Test
    public void drainingProviderIsOutOfService() {
        RpcServer server = newServer(18081);
        server.start(18081);
        server.markDraining();
        Health health = new RpcHealthIndicator(server).health();
        assertEquals(Status.OUT_OF_SERVICE, health.getStatus());
        assertEquals("draining", health.getDetails().get("state"));
    }

    private static RpcServer newServer(int port) {
        return new RpcServer(new FakeTransport(port), new SerializerFactory(), new DefaultContextMapper());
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
