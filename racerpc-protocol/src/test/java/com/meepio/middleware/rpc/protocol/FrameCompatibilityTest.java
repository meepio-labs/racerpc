package com.meepio.middleware.rpc.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.List;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

/**
 * 协议向前兼容：未知帧类型按长度跳过，连接继续可用；magic/版本/长度非法仍然断连。
 */
public class FrameCompatibilityTest {

    private static final int UNKNOWN_TYPE = 99;

    private final List<String> callbacks = new ArrayList<>();
    private final DefaultFrameCodec codec = new DefaultFrameCodec(CompressionConfig.none(),
            (code, bodyLength, attachLength) -> callbacks.add(code + ":" + bodyLength + ":" + attachLength));

    @Test
    public void unknownFrameTypeIsSkippedAndNextFrameDecodes() {
        ByteBuf wire = Unpooled.buffer();
        try {
            writeUnknownFrame(wire, UNKNOWN_TYPE, new byte[]{7, 7, 7});
            codec.encode(new Frame().setFrameType(FrameType.REQUEST).setRequestId(42L).setBody(new byte[]{1}), wire);

            Frame decoded = codec.decode(wire);
            assertNotNull("unknown frame must be skipped instead of closing the connection", decoded);
            assertEquals(FrameType.REQUEST, decoded.getFrameType());
            assertEquals(42L, decoded.getRequestId());
            assertEquals(1, callbacks.size());
            assertEquals(UNKNOWN_TYPE + ":3:0", callbacks.get(0));
            assertFalse("all bytes consumed", wire.isReadable());
        } finally {
            wire.release();
        }
    }

    @Test
    public void unknownFrameSplitAcrossReadsWaitsForWholeFrame() {
        ByteBuf wire = Unpooled.buffer();
        try {
            byte[] body = new byte[]{1, 2, 3, 4, 5};
            writeUnknownFrame(wire, UNKNOWN_TYPE, body);
            // 只喂到 body 的一半：必须回退读指针等半包，不能把未知帧当作完整帧跳过。
            int cut = ProtocolConstants.HEADER_LENGTH + 2;
            int full = wire.writerIndex();
            wire.writerIndex(cut);
            assertNull(codec.decode(wire));
            assertEquals(0, wire.readerIndex());

            wire.writerIndex(full);
            codec.encode(new Frame().setFrameType(FrameType.HEARTBEAT_PING).setRequestId(7L), wire);
            Frame decoded = codec.decode(wire);
            assertNotNull(decoded);
            assertEquals(FrameType.HEARTBEAT_PING, decoded.getFrameType());
            assertEquals(1, callbacks.size());
            assertFalse("all bytes consumed", wire.isReadable());
        } finally {
            wire.release();
        }
    }

    @Test(expected = FrameProtocolException.class)
    public void knownFrameWithUnknownCompressTypeStillCloses() {
        ByteBuf wire = Unpooled.buffer();
        try {
            writeUnknownFrame(wire, FrameType.REQUEST.code(), new byte[]{1});
            // 把 compressType 改成未定义值：已知帧类型无法解释 body，仍按协议污染处理。
            wire.setByte(7, 0x7F);
            codec.decode(wire);
        } finally {
            wire.release();
        }
    }

    private static void writeUnknownFrame(ByteBuf out, int frameTypeCode, byte[] body) {
        out.writeInt(ProtocolConstants.MAGIC);
        out.writeByte(ProtocolConstants.VERSION);
        out.writeByte(frameTypeCode);
        out.writeByte(SerializeType.PROTOBUF.code());
        out.writeByte(CompressType.NONE.code());
        out.writeByte(ConsistencyLevel.AP.code());
        out.writeByte(0);
        out.writeInt(11);
        out.writeLong(12L);
        out.writeInt(0);
        out.writeInt(body.length);
        out.writeInt(0);
        out.writeBytes(body);
    }
}
