package com.meepio.middleware.rpc.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;

/**
 * Frame golden 字节测试：双向断言 Java 编码与固定常量一致，且与 Go SDK 同一常量一致。
 * <p>
 * GOLDEN_HEX 同时嵌入 Java（此处）与 Go（racerpc-go/frame/frame_test.go GoldenHex），
 * 任一侧改动协议布局都会立刻被另一侧测试捕获——跨语言字节等价的双向护栏。
 * <p>
 * 字段值与 Go goldenFrame 一一对应；attachments 只放单个以规避跨语言 map 迭代序差异
 * （多 attachment 的语义等价由 round-trip 测试覆盖）。
 */
public class FrameGoldenTest {

    /** 与 racerpc-go/frame/frame_test.go GoldenHex 完全一致，双向断言。 */
    private static final String GOLDEN_HEX =
            "52414345010101000100000012341122334455667788000000070000000a00000014"
            + "68656c6c6f2d626f6479000100077472616365496400000005742d303031";

    @Test
    public void goldenHexMatches() {
        byte[] bytes = encodeGoldenFrame();
        String hex = toHex(bytes);
        assertEquals("Java frame bytes != golden (also embedded in Go GoldenHex)", GOLDEN_HEX, hex);
        // 便于人工核对：仍打印一次
        System.out.println("FRAME_GOLDEN_HEX=" + hex);
    }

    /** golden 编码与解码往返：验证 HEADER_LENGTH 修正后 decode 仍正确解析。 */
    @Test
    public void goldenRoundTrip() {
        byte[] bytes = encodeGoldenFrame();
        DefaultFrameCodec codec = new DefaultFrameCodec();
        ByteBuf in = Unpooled.wrappedBuffer(bytes);
        Frame decoded = codec.decode(in);
        assertEquals("all bytes consumed", 0, in.readableBytes());
        assertEquals(FrameType.REQUEST, decoded.getFrameType());
        assertEquals(SerializeType.PROTOBUF, decoded.getSerializeType());
        assertEquals(ConsistencyLevel.AP, decoded.getConsistencyLevel());
        assertEquals(0x1234, decoded.getStreamId());
        assertEquals(0x1122334455667788L, decoded.getRequestId());
        assertEquals(7, decoded.getSequence());
        assertEquals("hello-body", new String(decoded.getBody()));
        assertEquals("t-001", decoded.getAttachment("traceId"));
    }

    private byte[] encodeGoldenFrame() {
        Frame f = new Frame()
                .setVersion((byte) 1)
                .setFrameType(FrameType.REQUEST)
                .setSerializeType(SerializeType.PROTOBUF)
                .setCompressType(CompressType.NONE)
                .setConsistencyLevel(ConsistencyLevel.AP)
                .setStreamId(0x1234)
                .setRequestId(0x1122334455667788L)
                .setSequence(7)
                .setBody("hello-body".getBytes())
                .setAttachments(orderedAttachments());
        DefaultFrameCodec codec = new DefaultFrameCodec();
        ByteBuf buf = Unpooled.buffer();
        codec.encode(f, buf);
        byte[] bytes = new byte[buf.readableBytes()];
        buf.readBytes(bytes);
        return bytes;
    }

    private Map<String, String> orderedAttachments() {
        Map<String, String> m = new LinkedHashMap<String, String>();
        m.put("traceId", "t-001");
        return m;
    }

    private static String toHex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (byte x : b) sb.append(String.format("%02x", x & 0xff));
        return sb.toString();
    }
}
