package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.TlsSettings;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies the gRPC transport over a real TLS handshake.
 * <p>
 * Certificates come from {@code testdata/tls}. Paths are relative to this module.
 */
public class GrpcTlsTest {

    private static final String SERVER_CERT = "../testdata/tls/server.crt";
    private static final String SERVER_KEY = "../testdata/tls/server.key";
    private static final String CA_CERT = "../testdata/tls/ca.crt";

    @Test
    public void tlsRoundTripCarriesTheRequestBodyInBothDirections() throws Exception {
        TransportServer server = factory(serverTls()).createServer(0);
        server.bind(0, request -> request.getReplyWriter().accept(
                request.response(FrameType.RESPONSE).setBody(request.getBody())));
        Transport client = null;
        try {
            client = factory(clientTls()).createClient(endpoint(server.boundPort()));
            AtomicReference<Frame> response = new AtomicReference<>();
            CountDownLatch replied = new CountDownLatch(1);
            client.onFrame(frame -> {
                response.set(frame);
                replied.countDown();
            });

            client.send(request(7L, "grpc-over-tls"));

            assertTrue("no response over gRPC TLS", replied.await(10, TimeUnit.SECONDS));
            assertEquals(FrameType.RESPONSE, response.get().getFrameType());
            assertEquals(7L, response.get().getRequestId());
            assertArrayEquals("grpc-over-tls".getBytes(StandardCharsets.UTF_8), response.get().getBody());
        } finally {
            if (client != null) {
                client.close();
            }
            server.shutdownGracefully();
        }
    }

    @Test
    public void plaintextClientCannotCallATlsServer() throws Exception {
        TransportServer server = factory(serverTls()).createServer(0);
        server.bind(0, request -> request.getReplyWriter().accept(
                request.response(FrameType.RESPONSE).setBody(request.getBody())));
        Transport client = null;
        try {
            client = new GrpcTransportFactory().createClient(endpoint(server.boundPort()));
            AtomicReference<Frame> answer = new AtomicReference<>();
            CountDownLatch answered = new CountDownLatch(1);
            client.onFrame(frame -> {
                answer.set(frame);
                answered.countDown();
            });
            Frame request = request(9L, "plaintext");
            request.addAttachment("timeoutMillis", "3000");

            client.send(request);

            assertTrue("plaintext client got no answer at all", answered.await(10, TimeUnit.SECONDS));
            assertNotNull("plaintext client got an empty frame", answer.get());
            assertNotNull("plaintext client must not reach the TLS listener",
                    answer.get().getAttachment("errorCode"));
            assertTrue(answer.get().getBody() == null || answer.get().getBody().length == 0);
        } finally {
            if (client != null) {
                client.close();
            }
            server.shutdownGracefully();
        }
    }

    @Test
    public void serverTlsWithoutCertificateFailsFast() {
        try {
            factory(TlsSettings.builder().trustCert(CA_CERT).build()).createServer(0);
            fail("provider without certificate must not start a TLS listener");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("cert-chain"));
        }
    }

    @Test
    public void standardGrpcListenerWithoutCertificateFailsFast() {
        try {
            new StandardGrpcProtocol().createListener(TlsSettings.builder().trustCert(CA_CERT).build());
            fail("standard gRPC without certificate must not start a TLS listener");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("cert-chain"));
        }
    }

    private static TransportFactory factory(TlsSettings tls) {
        return new GrpcTransportFactory().withTls(tls);
    }

    private static TlsSettings serverTls() {
        return TlsSettings.builder().certChain(SERVER_CERT).privateKey(SERVER_KEY).build();
    }

    private static TlsSettings clientTls() {
        return TlsSettings.builder().trustCert(CA_CERT).build();
    }

    private static InstanceInfo endpoint(int port) {
        return new InstanceInfo().setHost("127.0.0.1").setPort(port);
    }

    private static Frame request(long requestId, String body) {
        return new Frame().setFrameType(FrameType.REQUEST).setRequestId(requestId)
                .setStreamId(1).setBody(body.getBytes(StandardCharsets.UTF_8));
    }
}
