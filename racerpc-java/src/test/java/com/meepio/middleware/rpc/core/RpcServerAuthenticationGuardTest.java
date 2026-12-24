package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.security.Principal;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.util.function.Consumer;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 未配置认证时的启动兜底：默认告警放行，require-auth 打开后启动必须失败。
 */
public class RpcServerAuthenticationGuardTest {

    @Test
    public void requireAuthenticationWithoutAuthenticatorFailsStartup() {
        RecordingTransport transport = new RecordingTransport();
        RpcServer server = newServer(transport);
        server.setRequireAuthentication(true);
        try {
            server.start(0);
            fail("expected startup to fail when authentication is required but missing");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("require-auth"));
        }
        assertFalse("no listener should be bound", transport.bound);
    }

    @Test
    public void warnModeStillStartsWithoutAuthenticator() {
        RecordingTransport transport = new RecordingTransport();
        newServer(transport).start(0);
        assertTrue(transport.bound);
    }

    @Test
    public void warnModeCanBeSilenced() {
        RecordingTransport transport = new RecordingTransport();
        RpcServer server = newServer(transport);
        server.setWarnOnDisabledAuthentication(false);
        server.start(0);
        assertTrue(transport.bound);
    }

    @Test
    public void requireAuthenticationIsSatisfiedOnceAuthenticatorIsSet() {
        RecordingTransport transport = new RecordingTransport();
        RpcServer server = newServer(transport);
        server.setRequireAuthentication(true);
        server.setAuthenticator(request -> new Principal("caller"));
        server.start(0);
        assertTrue(transport.bound);
    }

    private static RpcServer newServer(TransportServer transport) {
        return new RpcServer(transport, new SerializerFactory(), new DefaultContextMapper());
    }

    private static final class RecordingTransport implements TransportServer {
        private boolean bound;

        @Override
        public void bind(int port, Consumer<Frame> onFrame) {
            bound = true;
        }

        @Override
        public void shutdownGracefully() {
        }

        @Override
        public int boundPort() {
            return 0;
        }

        @Override
        public boolean isActive() {
            return bound;
        }
    }
}
