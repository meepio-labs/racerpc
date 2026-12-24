package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Exercises the native transport with real TLS handshakes over loopback.
 * <p>
 * Certificates come from {@code testdata/tls}. Paths are relative to this module.
 */
public class NativeTlsTest {

    private static final String SERVER_CERT = "../testdata/tls/server.crt";
    private static final String SERVER_KEY = "../testdata/tls/server.key";
    private static final String CLIENT_CERT = "../testdata/tls/client.crt";
    private static final String CLIENT_KEY = "../testdata/tls/client.key";
    private static final String CA_CERT = "../testdata/tls/ca.crt";

    @Test
    public void tlsRoundTripCarriesTheRequestBodyInBothDirections() throws Exception {
        TransportServer server = new NativeTransportFactory(0, 5000, serverTls()).createServer(0);
        server.bind(0, request -> request.getReplyWriter().accept(
                request.response(FrameType.RESPONSE).setBody(request.getBody())));
        Transport client = null;
        try {
            client = new NativeTransportFactory(0, 5000, clientTls())
                    .createClient(endpoint(server.boundPort()));
            AtomicReference<Frame> response = new AtomicReference<>();
            CountDownLatch replied = new CountDownLatch(1);
            client.onFrame(frame -> {
                response.set(frame);
                replied.countDown();
            });

            client.send(request(7L, "over-tls"));

            assertTrue("no response over TLS", replied.await(5, TimeUnit.SECONDS));
            assertEquals(FrameType.RESPONSE, response.get().getFrameType());
            assertEquals(7L, response.get().getRequestId());
            assertEquals(1, response.get().getStreamId());
            assertArrayEquals("over-tls".getBytes(StandardCharsets.UTF_8), response.get().getBody());
        } finally {
            closeQuietly(client);
            server.shutdownGracefully();
        }
    }

    @Test
    public void plaintextSocketCannotReachATlsServer() throws Exception {
        AtomicInteger handled = new AtomicInteger();
        TransportServer server = new NativeTransportFactory(0, 5000, serverTls()).createServer(0);
        server.bind(0, frame -> handled.incrementAndGet());
        try (Socket socket = new Socket("127.0.0.1", server.boundPort())) {
            socket.setSoTimeout(3000);
            socket.getOutputStream().write(requestHeader(1L));
            socket.getOutputStream().flush();

            assertEquals("TLS listener must not answer a plaintext RACE header",
                    -1, readOrClosed(socket));
            assertEquals(0, handled.get());
        } finally {
            server.shutdownGracefully();
        }
    }

    @Test
    public void mutualTlsRejectsAClientWithoutCertificate() throws Exception {
        AtomicInteger handled = new AtomicInteger();
        TransportServer server = new NativeTransportFactory(0, 5000, mutualTlsServer()).createServer(0);
        server.bind(0, frame -> handled.incrementAndGet());
        Transport client = null;
        try {
            client = new NativeTransportFactory(0, 5000, clientTls())
                    .createClient(endpoint(server.boundPort()));
            CountDownLatch replied = new CountDownLatch(1);
            client.onFrame(frame -> replied.countDown());
            try {
                client.send(request(11L, "no-certificate"));
            } catch (RuntimeException rejected) {
                // The handshake may already have been aborted before the write.
            }

            assertFalse("server accepted a client without certificate", replied.await(2, TimeUnit.SECONDS));
            assertEquals(0, handled.get());
        } finally {
            closeQuietly(client);
            server.shutdownGracefully();
        }
    }

    @Test
    public void mutualTlsAcceptsAClientWithCertificate() throws Exception {
        TransportServer server = new NativeTransportFactory(0, 5000, mutualTlsServer()).createServer(0);
        server.bind(0, request -> request.getReplyWriter().accept(
                request.response(FrameType.RESPONSE).setBody(request.getBody())));
        Transport client = null;
        try {
            client = new NativeTransportFactory(0, 5000, NativeTlsConfig.builder()
                    .certChain(CLIENT_CERT)
                    .privateKey(CLIENT_KEY)
                    .trustCert(CA_CERT)
                    .build()).createClient(endpoint(server.boundPort()));
            CountDownLatch replied = new CountDownLatch(1);
            client.onFrame(frame -> replied.countDown());

            client.send(request(13L, "mutual"));

            assertTrue("mutual TLS handshake did not deliver a reply", replied.await(5, TimeUnit.SECONDS));
        } finally {
            closeQuietly(client);
            server.shutdownGracefully();
        }
    }

    @Test
    public void tlsClientRejectsACertificateForAnotherHost() throws Exception {
        AtomicInteger handled = new AtomicInteger();
        TransportServer server = new NativeTransportFactory(0, 5000, serverTls()).createServer(0);
        server.bind(0, frame -> handled.incrementAndGet());
        Transport client = null;
        try {
            client = new NativeTransportFactory(0, 5000, NativeTlsConfig.builder()
                    .trustCert(CA_CERT)
                    .serverName("provider.internal")
                    .build()).createClient(endpoint(server.boundPort()));
            CountDownLatch replied = new CountDownLatch(1);
            client.onFrame(frame -> replied.countDown());

            try {
                client.send(request(17L, "wrong-host"));
            } catch (RuntimeException rejected) {
                // TLS may close before the transport reports the asynchronous write failure.
            }

            assertFalse("client accepted a certificate for another host",
                    replied.await(2, TimeUnit.SECONDS));
            assertEquals(0, handled.get());
        } finally {
            closeQuietly(client);
            server.shutdownGracefully();
        }
    }

    @Test
    public void serverTlsWithoutCertificateFailsFast() {
        try {
            new NativeTransportFactory(0, 5000,
                    NativeTlsConfig.builder().trustCert(CA_CERT).build()).createServer(0);
            fail("provider without certificate must not start a TLS listener");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("cert-chain"));
        }
    }

    @Test
    public void tlsConfigRejectsIncompleteOrConflictingSettings() {
        assertFalse(NativeTlsConfig.builder().build().isEnabled());
        assertIncompleteConfigRejected(NativeTlsConfig.builder().certChain(SERVER_CERT));
        assertIncompleteConfigRejected(NativeTlsConfig.builder().privateKey(SERVER_KEY));
        assertIncompleteConfigRejected(NativeTlsConfig.builder().requireClientAuth(true));
        assertIncompleteConfigRejected(NativeTlsConfig.builder()
                .trustCert(CA_CERT)
                .insecureSkipVerify(true));
    }

    private static void assertIncompleteConfigRejected(NativeTlsConfig.Builder builder) {
        try {
            builder.build();
            fail("expected the TLS configuration to be rejected");
        } catch (IllegalArgumentException expected) {
            // expected
        }
    }

    private static NativeTlsConfig serverTls() {
        return NativeTlsConfig.builder()
                .certChain(SERVER_CERT)
                .privateKey(SERVER_KEY)
                .build();
    }

    private static NativeTlsConfig mutualTlsServer() {
        return NativeTlsConfig.builder()
                .certChain(SERVER_CERT)
                .privateKey(SERVER_KEY)
                .trustCert(CA_CERT)
                .requireClientAuth(true)
                .build();
    }

    private static NativeTlsConfig clientTls() {
        return NativeTlsConfig.builder().trustCert(CA_CERT).build();
    }

    private static InstanceInfo endpoint(int port) {
        return new InstanceInfo().setHost("127.0.0.1").setPort(port);
    }

    private static Frame request(long requestId, String body) {
        return new Frame().setFrameType(FrameType.REQUEST).setRequestId(requestId)
                .setStreamId(1).setBody(body.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] requestHeader(long requestId) {
        return ByteBuffer.allocate(34)
                .putInt(0x52414345)
                .put((byte) 1)
                .put(FrameType.REQUEST.code())
                .put((byte) 1)
                .put((byte) 0)
                .put((byte) 1)
                .put((byte) 0)
                .putInt(1)
                .putLong(requestId)
                .putInt(0)
                .putInt(0)
                .putInt(0)
                .array();
    }

    private static int readOrClosed(Socket socket) throws IOException {
        try {
            return socket.getInputStream().read();
        } catch (IOException closed) {
            return -1;
        }
    }

    private static void closeQuietly(Transport client) {
        if (client != null) {
            client.close();
        }
    }
}
