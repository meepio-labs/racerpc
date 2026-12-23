package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.DefaultFrameCodec;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.Test;
import static org.junit.Assert.*;

public class FrameDecoderLimitsTest {
    @Test
    public void overLimitHeaderClosesEmbeddedChannelWithoutWaitingForBody() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());
        try {
            ByteBuf header = Unpooled.buffer();
            new DefaultFrameCodec().encode(new Frame().setFrameType(FrameType.REQUEST), header);
            header.setInt(26, ProtocolConstants.MAX_BODY_LENGTH + 1);
            assertFalse(channel.writeInbound(header));
            assertFalse(channel.isOpen());
            assertNull(channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
