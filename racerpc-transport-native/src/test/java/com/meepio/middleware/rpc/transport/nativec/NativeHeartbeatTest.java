package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.timeout.IdleStateEvent;
import org.junit.Test;

import java.io.DataInputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.Assert.*;

public class NativeHeartbeatTest {
    @Test
    public void serverRespondsWithoutCallingBusinessHandler() {
        EmbeddedChannel server = new EmbeddedChannel(new NativeHeartbeatHandler(0));
        try {
            assertFalse(server.writeInbound(frame(FrameType.HEARTBEAT_PING, Long.MIN_VALUE)));
            Frame pong = server.readOutbound();
            assertEquals(FrameType.HEARTBEAT_PONG, pong.getFrameType());
            assertEquals(Long.MIN_VALUE, pong.getRequestId());
            assertEquals(0, pong.getStreamId());
        } finally {
            server.finishAndReleaseAll();
        }
    }

    @Test
    public void standaloneProbeUsesNativeListenerEvenWithNoServices() throws Exception {
        NativeTransportServer server = new NativeTransportServer();
        server.bind(0, f -> { throw new AssertionError("heartbeat reached business dispatch"); });
        try (Socket socket = new Socket("127.0.0.1", server.boundPort())) {
            socket.setSoTimeout(2000);
            byte[] header = ByteBuffer.allocate(ProtocolConstants.HEADER_LENGTH)
                    .putInt(0x52414345).put((byte) 1).put((byte) 7).put((byte) 1)
                    .put((byte) 0).put((byte) 1).put((byte) 0).putInt(0)
                    .putLong(Long.MIN_VALUE).array();
            socket.getOutputStream().write(header);
            byte[] reply = new byte[34];
            new DataInputStream(socket.getInputStream()).readFully(reply);
            header[5] = 8;
            assertArrayEquals(header, reply);
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void activeClientProbesAnIdleSocketAndClosesItOnMissingPong() throws Exception {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            InstanceInfo endpoint = new InstanceInfo().setHost("127.0.0.1").setPort(listener.getLocalPort());
            Transport client = new NativeTransportFactory(50, 350).createClient(endpoint);
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(3000);
                DataInputStream input = new DataInputStream(peer.getInputStream());
                CountDownLatch disconnected = new CountDownLatch(1);
                client.onDisconnect(disconnected::countDown);
                byte[] first = new byte[ProtocolConstants.HEADER_LENGTH];
                input.readFully(first);
                assertEquals(7, first[5]);
                first[5] = 8;
                peer.getOutputStream().write(first);
                byte[] next = new byte[first.length];
                input.readFully(next);
                assertEquals(7, next[5]);
                assertNotEquals(ByteBuffer.wrap(first).getLong(14), ByteBuffer.wrap(next).getLong(14));
                assertTrue(disconnected.await(3, TimeUnit.SECONDS));
                assertFalse(client.isActive());
            } finally {
                client.close();
            }
        }
    }

    @Test
    public void onlyPongForCurrentProbeCancelsDeadline() {
        EmbeddedChannel client = new EmbeddedChannel(new NativeHeartbeatHandler(1000));
        try {
            long first = startProbe(client);
            client.writeInbound(frame(FrameType.HEARTBEAT_PONG, first));
            client.advanceTimeBy(2, TimeUnit.SECONDS);
            client.runScheduledPendingTasks();
            assertTrue(client.isActive());

            long next = startProbe(client);
            assertNotEquals(first, next);
            client.pipeline().fireUserEventTriggered(IdleStateEvent.READER_IDLE_STATE_EVENT);
            assertNull(client.readOutbound());
            client.writeInbound(frame(FrameType.HEARTBEAT_PONG, first));
            Frame response = frame(FrameType.RESPONSE, next);
            client.writeInbound(response);
            assertSame(response, client.readInbound());
            client.advanceTimeBy(2, TimeUnit.SECONDS);
            client.runScheduledPendingTasks();
            assertFalse(client.isActive());
        } finally {
            client.finishAndReleaseAll();
        }
    }

    private static long startProbe(EmbeddedChannel channel) {
        channel.pipeline().fireUserEventTriggered(IdleStateEvent.READER_IDLE_STATE_EVENT);
        Frame ping = channel.readOutbound();
        assertEquals(FrameType.HEARTBEAT_PING, ping.getFrameType());
        return ping.getRequestId();
    }

    private static Frame frame(FrameType type, long id) {
        return new Frame().setFrameType(type).setRequestId(id);
    }
}
