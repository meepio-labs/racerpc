package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

public class NativeReplyRoutingTest {
    @Test
    public void replyUsesOriginatingChannelWhenConnectionLocalIdsMatch() {
        AtomicReference<Frame> firstRequest = new AtomicReference<>();
        AtomicReference<Frame> secondRequest = new AtomicReference<>();
        EmbeddedChannel first = new EmbeddedChannel(new ServerFrameHandler(firstRequest::set, null));
        EmbeddedChannel second = new EmbeddedChannel(new ServerFrameHandler(secondRequest::set, null));
        try {
            first.writeInbound(new Frame().setFrameType(FrameType.REQUEST).setRequestId(1));
            second.writeInbound(new Frame().setFrameType(FrameType.REQUEST).setRequestId(1));
            Frame firstReply = firstRequest.get().response(FrameType.RESPONSE);
            Frame secondReply = secondRequest.get().response(FrameType.RESPONSE);
            NativeResponseWriter writer = new NativeResponseWriter();
            writer.accept(secondReply);
            writer.accept(firstReply);
            assertSame(firstReply, first.readOutbound());
            assertSame(secondReply, second.readOutbound());
            assertNull(first.readOutbound());
            assertNull(second.readOutbound());
        } finally {
            first.finishAndReleaseAll();
            second.finishAndReleaseAll();
        }
    }
}
