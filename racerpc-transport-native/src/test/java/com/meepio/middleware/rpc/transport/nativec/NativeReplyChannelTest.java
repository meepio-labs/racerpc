package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ReplyChannel;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class NativeReplyChannelTest {

    @Test
    public void bindsReplyChannelAndReusesItAcrossFramesOnSameConnection() {
        List<Frame> requests = new ArrayList<>();
        EmbeddedChannel channel = new EmbeddedChannel(new ServerFrameHandler(requests::add, null));
        try {
            channel.writeInbound(new Frame().setFrameType(FrameType.REQUEST).setRequestId(1));
            channel.writeInbound(new Frame().setFrameType(FrameType.REQUEST).setRequestId(2));

            ReplyChannel replyChannel = requests.get(0).getReplyChannel();
            assertNotNull(replyChannel);
            assertSame(replyChannel, requests.get(1).getReplyChannel());
            assertTrue(replyChannel.isActive());
            assertTrue(replyChannel.isWritable());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    public void replyChannelWriteDeliversFrameToConnection() {
        AtomicReference<Frame> request = new AtomicReference<>();
        EmbeddedChannel channel = new EmbeddedChannel(new ServerFrameHandler(request::set, null));
        try {
            channel.writeInbound(new Frame().setFrameType(FrameType.REQUEST).setRequestId(7));
            Frame reply = request.get().response(FrameType.RESPONSE);
            AtomicReference<Throwable> failure = new AtomicReference<>();

            request.get().getReplyChannel().write(reply, failure::set);

            assertNull(failure.get());
            assertSame(reply, channel.readOutbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    public void writeCallbackReportsFailureAfterConnectionClosed() {
        AtomicReference<Frame> request = new AtomicReference<>();
        EmbeddedChannel channel = new EmbeddedChannel(new ServerFrameHandler(request::set, null));
        try {
            channel.writeInbound(new Frame().setFrameType(FrameType.REQUEST).setRequestId(9));
            ReplyChannel replyChannel = request.get().getReplyChannel();
            channel.close();

            AtomicReference<Throwable> failure = new AtomicReference<>();
            replyChannel.write(request.get().response(FrameType.RESPONSE), failure::set);

            assertFalse(replyChannel.isActive());
            assertNotNull(failure.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    public void awaitWritableReturnsFalseOnceConnectionIsClosed() throws Exception {
        NativeReplyChannel.WritabilityMonitor monitor = new NativeReplyChannel.WritabilityMonitor();
        EmbeddedChannel channel = new EmbeddedChannel(new WritabilitySignalHandler(monitor));
        try {
            channel.attr(NativeReplyChannel.MONITOR).set(monitor);
            NativeReplyChannel replyChannel = new NativeReplyChannel(channel);
            assertTrue(replyChannel.awaitWritable(50L));

            channel.close();
            assertFalse(replyChannel.awaitWritable(500L));
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
