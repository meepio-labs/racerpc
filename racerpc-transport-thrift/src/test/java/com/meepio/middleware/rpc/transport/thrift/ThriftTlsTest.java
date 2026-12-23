package com.meepio.middleware.rpc.transport.thrift;

import com.meepio.middleware.rpc.transport.ProviderProtocol;
import com.meepio.middleware.rpc.transport.TlsSettings;
import org.apache.thrift.TConfiguration;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TMessage;
import org.apache.thrift.protocol.TMessageType;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.transport.TMemoryBuffer;
import org.apache.thrift.transport.TMemoryInputTransport;
import org.junit.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Arrays;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies the Thrift listener over a real TLS handshake.
 * <p>
 * A TLS client still speaks plain Thrift framing after the handshake, so the test sends one
 * unknown-method call and expects the standard Thrift exception frame back.
 */
public class ThriftTlsTest {

    private static final String SERVER_CERT = "../testdata/tls/server.crt";
    private static final String SERVER_KEY = "../testdata/tls/server.key";
    private static final String CA_CERT = "../testdata/tls/ca.crt";

    @Test
    public void tlsClientReceivesAThriftExceptionForAnUnknownMethod() throws Exception {
        ProviderProtocol.Listener listener = new ThriftProtocol().createListener(serverTls());
        listener.bind(0, frame -> { });
        try (SSLSocket socket = (SSLSocket) clientContext().getSocketFactory()
                .createSocket("127.0.0.1", listener.boundPort())) {
            socket.setSoTimeout(10_000);
            socket.startHandshake();

            socket.getOutputStream().write(framedCall("ping:missing", 42));
            socket.getOutputStream().flush();

            byte[] reply = readFrame(socket);
            TProtocol input = new TBinaryProtocol(new TMemoryInputTransport(new TConfiguration(), reply));
            TMessage message = input.readMessageBegin();
            assertEquals("Thrift reply must carry the request sequence id", 42, message.seqid);
            assertEquals(TMessageType.EXCEPTION, message.type);
        } finally {
            listener.shutdownGracefully();
        }
    }

    @Test
    public void plaintextClientCannotReachATlsThriftListener() throws Exception {
        ProviderProtocol.Listener listener = new ThriftProtocol().createListener(serverTls());
        listener.bind(0, frame -> { });
        try (Socket socket = new Socket("127.0.0.1", listener.boundPort())) {
            socket.setSoTimeout(3000);
            socket.getOutputStream().write(framedCall("ping:missing", 42));
            socket.getOutputStream().flush();

            byte[] answer = readUntilClosed(socket.getInputStream());
            assertFalse("TLS listener sent a Thrift reply to a plaintext client", isThriftReply(answer));
        } finally {
            listener.shutdownGracefully();
        }
    }

    @Test
    public void tlsListenerWithoutCertificateFailsFast() {
        try {
            new ThriftProtocol().createListener(TlsSettings.builder().trustCert(CA_CERT).build());
            fail("provider without certificate must not start a TLS listener");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("cert-chain"));
        }
    }

    private static TlsSettings serverTls() {
        return TlsSettings.builder().certChain(SERVER_CERT).privateKey(SERVER_KEY).build();
    }

    private static SSLContext clientContext() throws Exception {
        CertificateFactory certificates = CertificateFactory.getInstance("X.509");
        Certificate ca;
        try (InputStream in = new FileInputStream(CA_CERT)) {
            ca = certificates.generateCertificate(in);
        }
        KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
        store.load(null, null);
        store.setCertificateEntry("ca", ca);
        TrustManagerFactory managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(store);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, managers.getTrustManagers(), null);
        return context;
    }

    private static byte[] framedCall(String name, int sequenceId) throws Exception {
        TMemoryBuffer buffer = new TMemoryBuffer(256);
        TProtocol out = new TBinaryProtocol(buffer);
        out.writeMessageBegin(new TMessage(name, TMessageType.CALL, sequenceId));
        out.writeStructBegin(new TStruct("args"));
        out.writeFieldStop();
        out.writeStructEnd();
        out.writeMessageEnd();
        byte[] payload = Arrays.copyOf(buffer.getArray(), buffer.length());
        ByteBuffer frame = ByteBuffer.allocate(4 + payload.length);
        frame.putInt(payload.length).put(payload);
        return frame.array();
    }

    private static byte[] readFrame(Socket socket) throws IOException {
        InputStream in = socket.getInputStream();
        byte[] header = new byte[4];
        readFully(in, header);
        int length = ByteBuffer.wrap(header).getInt();
        byte[] payload = new byte[length];
        readFully(in, payload);
        return payload;
    }

    /** Reads until the peer closes or the socket read times out. */
    private static byte[] readUntilClosed(InputStream in) throws IOException {
        ByteArrayOutputStream collected = new ByteArrayOutputStream();
        byte[] chunk = new byte[256];
        try {
            int read;
            while ((read = in.read(chunk)) != -1) {
                collected.write(chunk, 0, read);
            }
        } catch (SocketTimeoutException stillOpen) {
            // The listener neither answered nor closed within the socket timeout.
        }
        return collected.toByteArray();
    }

    private static boolean isThriftReply(byte[] answer) {
        if (answer.length < 4) {
            return false;
        }
        int length = ByteBuffer.wrap(answer, 0, 4).getInt();
        return length == answer.length - 4;
    }

    private static void readFully(InputStream in, byte[] target) throws IOException {
        int offset = 0;
        while (offset < target.length) {
            int read = in.read(target, offset, target.length - offset);
            if (read < 0) {
                throw new IOException("connection closed after " + offset + " bytes");
            }
            offset += read;
        }
    }
}
