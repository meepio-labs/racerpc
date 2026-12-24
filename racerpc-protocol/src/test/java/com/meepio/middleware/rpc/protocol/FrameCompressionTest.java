package com.meepio.middleware.rpc.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * RACE v1 正文压缩与版本兼容测试。
 * <p>
 * FIXTURE_HEX 由 Python gzip.compress(mtime=0) 生成，同样嵌入 Go/Python/Node 测试，
 * 用于锁定“压缩字节可以被任意一端解开”这一跨语言约束。
 */
public class FrameCompressionTest {

    private static final String FIXTURE_PLAIN = repeat("RACE-gzip-fixture:", 16);
    private static final String FIXTURE_HEX =
            "1f8b08000000000002ff0b727476d54dafca2cd04dcbac28292d4ab50a1a1541120100b00b76a420010000";

    @Test
    public void gzipRoundTripCompressesWireBody() {
        byte[] body = repeat("compress-me-", 600).getBytes(StandardCharsets.UTF_8);
        DefaultFrameCodec codec = new DefaultFrameCodec(CompressionConfig.gzip(0));

        byte[] bytes = encode(codec, frame(body));
        assertEquals("wire compressType", CompressType.GZIP.code(), bytes[7]);
        assertTrue("compressed body must be smaller, got " + readInt(bytes, 26) + " vs " + body.length,
                readInt(bytes, 26) < body.length);

        Frame decoded = decode(codec, bytes);
        assertEquals(CompressType.GZIP, decoded.getCompressType());
        assertArrayEquals(body, decoded.getBody());
    }

    @Test
    public void smallBodyStaysPlain() {
        byte[] body = "tiny".getBytes(StandardCharsets.UTF_8);
        DefaultFrameCodec codec = new DefaultFrameCodec(CompressionConfig.gzip(1024));
        byte[] bytes = encode(codec, frame(body));
        assertEquals("below threshold must stay NONE", CompressType.NONE.code(), bytes[7]);
        assertArrayEquals(body, decode(codec, bytes).getBody());
    }

    @Test
    public void negativeThresholdFallsBackToDefault() {
        CompressionConfig config = CompressionConfig.gzip(-1);
        assertEquals(CompressionConfig.DEFAULT_MIN_BYTES, config.getMinBytes());
        assertFalse(config.shouldCompress(CompressionConfig.DEFAULT_MIN_BYTES - 1));
        assertTrue(config.shouldCompress(CompressionConfig.DEFAULT_MIN_BYTES));
    }

    @Test
    public void incompressibleBodyFallsBackToPlain() {
        byte[] body = new byte[512];
        new Random(42).nextBytes(body);
        DefaultFrameCodec codec = new DefaultFrameCodec(CompressionConfig.gzip(0));
        byte[] bytes = encode(codec, frame(body));
        assertEquals("no gain must keep NONE", CompressType.NONE.code(), bytes[7]);
        assertArrayEquals(body, decode(codec, bytes).getBody());
    }

    @Test
    public void decodesCrossLanguageFixture() {
        byte[] gzip = fromHex(FIXTURE_HEX);
        ByteBuf wire = Unpooled.buffer();
        writeHeader(wire, ProtocolConstants.VERSION, CompressType.GZIP.code(), gzip.length);
        wire.writeBytes(gzip);

        Frame decoded = new DefaultFrameCodec().decode(wire);
        assertEquals(0, wire.readableBytes());
        assertEquals(FIXTURE_PLAIN, new String(decoded.getBody(), StandardCharsets.UTF_8));
    }

    @Test
    public void snappyIsRejectedOnBothSides() {
        DefaultFrameCodec codec = new DefaultFrameCodec(CompressionConfig.none());
        try {
            encode(codec, frame("x".getBytes(StandardCharsets.UTF_8)).setCompressType(CompressType.SNAPPY));
            fail("encode should reject SNAPPY");
        } catch (FrameProtocolException expected) {
            assertTrue(expected.getMessage().contains("SNAPPY"));
        }

        ByteBuf wire = Unpooled.buffer();
        writeHeader(wire, ProtocolConstants.VERSION, CompressType.SNAPPY.code(), 1);
        wire.writeByte('x');
        try {
            codec.decode(wire);
            fail("decode should reject SNAPPY");
        } catch (FrameProtocolException expected) {
            assertTrue(expected.getMessage().contains("SNAPPY"));
        }
    }

    @Test
    public void otherVersionsAreRejected() {
        DefaultFrameCodec codec = new DefaultFrameCodec();
        try {
            encode(codec, frame("x".getBytes(StandardCharsets.UTF_8)).setVersion((byte) 2));
            fail("encode should reject v2");
        } catch (FrameProtocolException expected) {
            assertTrue(expected.getMessage().contains("version"));
        }

        ByteBuf wire = Unpooled.buffer();
        writeHeader(wire, (byte) 2, CompressType.NONE.code(), 1);
        wire.writeByte('x');
        try {
            codec.decode(wire);
            fail("decode should reject v2");
        } catch (FrameProtocolException expected) {
            assertTrue(expected.getMessage().contains("version"));
        }
    }

    @Test
    public void decompressionBombIsRejected() {
        byte[] gzip = FrameCompression.gzip(new byte[1024 * 1024]);
        try {
            FrameCompression.gunzip(gzip, 4096);
            fail("decompressed size must be bounded");
        } catch (FrameProtocolException expected) {
            assertTrue(expected.getMessage().contains("exceeds limit"));
        }
    }

    @Test
    public void emptyBodyMarkedGzipIsRejected() {
        try {
            FrameCompression.gunzip(new byte[0], ProtocolConstants.MAX_BODY_LENGTH);
            fail("empty body marked as GZIP must be rejected");
        } catch (FrameProtocolException expected) {
            assertTrue(expected.getMessage().contains("empty body"));
        }
    }

    private static Frame frame(byte[] body) {
        return new Frame()
                .setVersion(ProtocolConstants.VERSION)
                .setFrameType(FrameType.REQUEST)
                .setSerializeType(SerializeType.PROTOBUF)
                .setCompressType(CompressType.NONE)
                .setConsistencyLevel(ConsistencyLevel.AP)
                .setStreamId(1)
                .setRequestId(9L)
                .setSequence(0)
                .setBody(body);
    }

    private static byte[] encode(DefaultFrameCodec codec, Frame frame) {
        ByteBuf buf = Unpooled.buffer();
        codec.encode(frame, buf);
        byte[] bytes = new byte[buf.readableBytes()];
        buf.readBytes(bytes);
        return bytes;
    }

    private static Frame decode(DefaultFrameCodec codec, byte[] bytes) {
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        Frame frame = codec.decode(buf);
        assertEquals("all bytes consumed", 0, buf.readableBytes());
        return frame;
    }

    private static void writeHeader(ByteBuf out, byte version, byte compressType, int bodyLength) {
        out.writeInt(ProtocolConstants.MAGIC);
        out.writeByte(version);
        out.writeByte(FrameType.REQUEST.code());
        out.writeByte(SerializeType.PROTOBUF.code());
        out.writeByte(compressType);
        out.writeByte(ConsistencyLevel.AP.code());
        out.writeByte(0);
        out.writeInt(1);
        out.writeLong(9L);
        out.writeInt(0);
        out.writeInt(bodyLength);
        out.writeInt(0);
    }

    private static int readInt(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xff) << 24) | ((bytes[offset + 1] & 0xff) << 16)
                | ((bytes[offset + 2] & 0xff) << 8) | (bytes[offset + 3] & 0xff);
    }

    private static byte[] fromHex(String hex) {
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    private static String repeat(String value, int times) {
        StringBuilder sb = new StringBuilder(value.length() * times);
        for (int i = 0; i < times; i++) {
            sb.append(value);
        }
        return sb.toString();
    }
}
