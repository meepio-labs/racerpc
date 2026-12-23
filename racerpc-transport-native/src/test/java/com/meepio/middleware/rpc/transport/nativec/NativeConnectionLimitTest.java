package com.meepio.middleware.rpc.transport.nativec;

import org.junit.Test;

import java.net.Socket;
import java.net.SocketTimeoutException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class NativeConnectionLimitTest {

    @Test
    public void rejectsConnectionsOverLimit() throws Exception {
        NativeTransportServer server = new NativeTransportServer();
        server.setMaxConnections(1);
        server.bind(0, frame -> { });
        try {
            Socket first = new Socket("127.0.0.1", server.boundPort());
            first.setSoTimeout(3000);
            awaitActive(server, 1);

            Socket second = new Socket("127.0.0.1", server.boundPort());
            second.setSoTimeout(3000);
            assertEquals(-1, second.getInputStream().read());
            second.close();

            first.setSoTimeout(300);
            try {
                first.getInputStream().read();
                fail("first connection should stay open");
            } catch (SocketTimeoutException expected) {
                // no data, connection is still open
            }
            assertEquals(1, server.activeConnections());

            first.close();
            awaitActive(server, 0);

            Socket third = new Socket("127.0.0.1", server.boundPort());
            third.setSoTimeout(3000);
            awaitActive(server, 1);
            third.close();
        } finally {
            server.shutdownGracefully();
        }
    }

    private static void awaitActive(NativeTransportServer server, int expected) throws Exception {
        long deadline = System.currentTimeMillis() + 3000;
        while (server.activeConnections() != expected) {
            if (System.currentTimeMillis() > deadline) {
                fail("active connections=" + server.activeConnections() + ", want " + expected);
            }
            Thread.sleep(10);
        }
    }
}
