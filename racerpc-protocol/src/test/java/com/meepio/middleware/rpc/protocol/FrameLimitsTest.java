package com.meepio.middleware.rpc.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.Collections;
import java.util.Map;
import org.junit.Test;
import static org.junit.Assert.*;

public class FrameLimitsTest {
    private final DefaultFrameCodec codec = new DefaultFrameCodec();

    private Frame request() {
        return new Frame().setFrameType(FrameType.REQUEST);
    }

    @Test
    public void inclusiveLimitsRoundTripAndRejectOversizeWritesAtomically() {
        ByteBuf buf = Unpooled.buffer();
        try {
            String value = new String(new char[ProtocolConstants.MAX_ATTACH_LENGTH - 9]);
            Frame frame = request().setBody(new byte[ProtocolConstants.MAX_BODY_LENGTH]).addAttachment("k", value);
            codec.encode(frame, buf);
            Frame decoded = codec.decode(buf);
            assertEquals(ProtocolConstants.MAX_BODY_LENGTH, decoded.getBody().length);
            assertEquals(value, decoded.getAttachment("k"));

            int end = buf.writerIndex();
            frame.addAttachment("k", value + "a");
            assertThrows(FrameProtocolException.class, () -> codec.encode(frame, buf));
            assertEquals(end, buf.writerIndex());
            frame.setBody(new byte[ProtocolConstants.MAX_BODY_LENGTH + 1]).setAttachments(null);
            assertThrows(FrameProtocolException.class, () -> codec.encode(frame, buf));
            assertEquals(end, buf.writerIndex());
        } finally {
            buf.release();
        }
    }

    @Test
    public void splitAndAdjacentFramesPreserveReaderIndexAndOrder() {
        ByteBuf wire = Unpooled.buffer();
        try {
            wire.writeByte(0);
            wire.readByte();
            codec.encode(request().setRequestId(1).setBody(new byte[]{1, 2}), wire);
            codec.encode(request().setRequestId(2), wire);
            int end = wire.writerIndex();
            for (int n = 0; n < ProtocolConstants.HEADER_LENGTH + 2; n++) {
                wire.writerIndex(1 + n);
                assertNull(codec.decode(wire));
                assertEquals(1, wire.readerIndex());
            }
            wire.writerIndex(end);
            assertEquals(1, codec.decode(wire).getRequestId());
            assertEquals(2, codec.decode(wire).getRequestId());
            assertFalse(wire.isReadable());
        } finally {
            wire.release();
        }
    }

    @Test
    public void validatesLengthsAndHeaderFieldsAsSoonAsHeaderIsComplete() {
        ByteBuf header = Unpooled.buffer();
        try {
            codec.encode(request(), header);
            for (int offset : new int[]{26, 30}) {
                int limit = offset == 26 ? ProtocolConstants.MAX_BODY_LENGTH : ProtocolConstants.MAX_ATTACH_LENGTH;
                for (int length : new int[]{-1, limit + 1}) {
                    header.setInt(offset, length).readerIndex(0);
                    assertThrows(FrameProtocolException.class, () -> codec.decode(header));
                }
                header.setInt(offset, 0);
            }
            for (int offset : new int[]{0, 4, 5, 6, 7, 8}) {
                int original = header.getByte(offset);
                header.setByte(offset, 127).readerIndex(0);
                assertThrows(FrameProtocolException.class, () -> codec.decode(header));
                header.setByte(offset, original);
            }
        } finally {
            header.release();
        }
    }

    @Test
    public void rejectsCompressionFlagsBecauseV1HasNoCompression() {
        ByteBuf wire = Unpooled.buffer();
        try {
            codec.encode(request(), wire);
            // 偏移 7 是 compressType。GZIP/SNAPPY 只有枚举占位，没有解压实现，
            // 放行会让压缩字节进入反序列化，因此解码期直接判协议错误。
            for (byte code : new byte[]{CompressType.GZIP.code(), CompressType.SNAPPY.code()}) {
                wire.setByte(7, code).readerIndex(0);
                assertThrows(FrameProtocolException.class, () -> codec.decode(wire));
            }
            wire.setByte(7, CompressType.NONE.code()).readerIndex(0);
            assertEquals(0, codec.decode(wire).getRequestId());
        } finally {
            wire.release();
        }
    }

    @Test
    public void rejectsIncompleteAttachmentEntriesAndExtraBytes() {
        DefaultAttachmentsCodec attachments = new DefaultAttachmentsCodec();
        byte[] encoded = attachments.encode(Collections.singletonMap("路径", "你好"));
        assertEquals("你好", attachments.decode(encoded).get("路径"));
        for (int n = 1; n < encoded.length; n++) {
            byte[] truncated = java.util.Arrays.copyOf(encoded, n);
            assertThrows(FrameProtocolException.class, () -> attachments.decode(truncated));
        }
        byte[] padded = java.util.Arrays.copyOf(encoded, encoded.length + 1);
        assertThrows(FrameProtocolException.class, () -> attachments.decode(padded));
    }

    @Test
    public void nullFromCustomEncoderFailsBeforeWriting() {
        DefaultFrameCodec custom = new DefaultFrameCodec(new DefaultAttachmentsCodec() {
            @Override
            public byte[] encode(Map<String, String> attachments) { return null; }
        });
        ByteBuf buf = Unpooled.buffer();
        try {
            assertThrows(FrameProtocolException.class, () -> custom.encode(request(), buf));
            assertEquals(0, buf.writerIndex());
        } finally {
            buf.release();
        }
    }
}
