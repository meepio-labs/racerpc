package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ReplyChannel;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.SerializeException;
import com.meepio.middleware.rpc.serialize.Serializer;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** 流式发送背压与异步写失败语义：只有提供 ReplyChannel 的传输才启用等待。 */
public class StreamSenderBackpressureTest {

    private static final Serializer UTF8 = new Serializer() {
        @Override
        public byte[] serialize(Object obj) {
            return String.valueOf(obj).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public <T> T deserialize(byte[] bytes, Class<T> clazz) throws SerializeException {
            throw new SerializeException("not used");
        }

        @Override
        public SerializeType type() {
            return SerializeType.JSON;
        }
    };

    @Test(timeout = 5000)
    public void fullWriteBufferEndsStreamWithLimit() {
        FakeReplyChannel channel = new FakeReplyChannel(false, true);
        StreamSender sender = sender(channel, 100L, 0L);

        long start = System.nanoTime();
        try {
            sender.send("piece");
            fail("expected LIMIT while the write buffer stays full");
        } catch (RpcException expected) {
            assertEquals(RpcErrorCode.LIMIT, expected.getCode());
        }
        long waitedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue("should wait for the configured timeout, waited " + waitedMillis + "ms",
                waitedMillis >= 80L);

        assertEquals(1, channel.written.size());
        Frame reset = channel.written.get(0);
        assertEquals(FrameType.STREAM_RST, reset.getFrameType());
        assertEquals("LIMIT", reset.getAttachment("errorCode"));
        assertTrue(sender.isClosed());

        try {
            sender.send("late");
            fail("a terminated stream must reject further sends");
        } catch (RpcException closed) {
            assertEquals(RpcErrorCode.BAD_REQUEST, closed.getCode());
        }
    }

    @Test(timeout = 5000)
    public void pendingBytesOverLimitFailsImmediately() {
        FakeReplyChannel channel = new FakeReplyChannel(true, true);
        channel.completeInline = false;
        StreamSender sender = sender(channel, 5000L, 10L);

        sender.send("123456");
        assertEquals(6L, sender.getPendingBytes());

        try {
            sender.send("123456");
            fail("expected LIMIT once pending bytes exceed the cap");
        } catch (RpcException expected) {
            assertEquals(RpcErrorCode.LIMIT, expected.getCode());
        }
        assertEquals(2, channel.written.size());
        assertEquals(FrameType.STREAM_DATA, channel.written.get(0).getFrameType());
        assertEquals(FrameType.STREAM_RST, channel.written.get(1).getFrameType());
    }

    @Test(timeout = 5000)
    public void asynchronousWriteFailureTerminatesStream() {
        FakeReplyChannel channel = new FakeReplyChannel(true, true);
        channel.failNext.writeFailure = new IOException("peer reset");
        StreamSender sender = sender(channel, 5000L, 0L);

        try {
            sender.send("piece");
            fail("expected NETWORK after the write future failed");
        } catch (RpcException expected) {
            assertEquals(RpcErrorCode.NETWORK, expected.getCode());
        }
        assertTrue(sender.isClosed());
        assertEquals(0L, sender.getPendingBytes());

        sender.close();
        assertEquals("a failed stream must not append a normal CLOSE", 1, channel.written.size());
    }

    @Test(timeout = 5000)
    public void writableChannelStreamsAndClosesOnce() {
        FakeReplyChannel channel = new FakeReplyChannel(true, true);
        StreamSender sender = sender(channel, 5000L, 0L);

        sender.send("a");
        sender.send("bb");
        sender.close();
        sender.close();

        assertEquals(3, channel.written.size());
        assertEquals(FrameType.STREAM_DATA, channel.written.get(0).getFrameType());
        assertEquals(1, channel.written.get(0).getSequence());
        assertEquals(FrameType.STREAM_DATA, channel.written.get(1).getFrameType());
        assertEquals(2, channel.written.get(1).getSequence());
        assertEquals(FrameType.STREAM_CLOSE, channel.written.get(2).getFrameType());
        assertEquals(0L, sender.getPendingBytes());
    }

    @Test(timeout = 5000)
    public void cancelWakesBlockedSend() throws Exception {
        FakeReplyChannel channel = new FakeReplyChannel(false, true);
        StreamSender sender = sender(channel, 30_000L, 0L);
        AtomicReference<RpcException> failure = new AtomicReference<>();
        Thread pusher = new Thread(() -> {
            try {
                sender.send("piece");
            } catch (RpcException expected) {
                failure.set(expected);
            }
        });
        pusher.start();
        Thread.sleep(100L);
        sender.cancel();
        pusher.join(2000L);

        assertFalse("cancel should release the blocked sender", pusher.isAlive());
        assertEquals(RpcErrorCode.BAD_REQUEST, failure.get().getCode());
        assertTrue(channel.written.isEmpty());
    }

    @Test(timeout = 5000)
    public void inactiveChannelFailsWithNetworkWithoutReset() {
        FakeReplyChannel channel = new FakeReplyChannel(false, false);
        StreamSender sender = sender(channel, 5000L, 0L);

        try {
            sender.send("piece");
            fail("expected NETWORK when the connection is gone");
        } catch (RpcException expected) {
            assertEquals(RpcErrorCode.NETWORK, expected.getCode());
        }
        assertTrue(channel.written.isEmpty());
    }

    @Test(timeout = 5000)
    public void transportWithoutReplyChannelKeepsFireAndForgetSemantics() {
        List<Frame> written = Collections.synchronizedList(new ArrayList<Frame>());
        Frame request = new Frame().setFrameType(FrameType.STREAM_OPEN).setStreamId(3).setRequestId(4);
        StreamSender sender = new StreamSender(request, written::add, UTF8);

        sender.send("a");
        sender.send("b");
        sender.close();

        assertEquals(3, written.size());
        assertEquals(FrameType.STREAM_DATA, written.get(0).getFrameType());
        assertEquals(FrameType.STREAM_CLOSE, written.get(2).getFrameType());
        assertNull(request.getReplyChannel());
    }

    private static StreamSender sender(FakeReplyChannel channel, long writeTimeoutMillis, long maxPendingBytes) {
        Frame request = new Frame().setFrameType(FrameType.STREAM_OPEN)
                .setStreamId(7).setRequestId(9).setReplyChannel(channel);
        return new StreamSender(request, channel::write, UTF8, writeTimeoutMillis, maxPendingBytes);
    }

    private static final class FakeReplyChannel implements ReplyChannel {

        private final AtomicBoolean writable;
        private final boolean active;
        private final List<Frame> written = Collections.synchronizedList(new ArrayList<Frame>());
        private final WriteFailure failNext = new WriteFailure();
        private volatile boolean completeInline = true;

        private FakeReplyChannel(boolean writable, boolean active) {
            this.writable = new AtomicBoolean(writable);
            this.active = active;
        }

        @Override
        public boolean isWritable() {
            return writable.get();
        }

        @Override
        public boolean isActive() {
            return active;
        }

        @Override
        public boolean awaitWritable(long timeoutMillis) throws InterruptedException {
            Thread.sleep(Math.max(1L, Math.min(2L, timeoutMillis)));
            return writable.get();
        }

        @Override
        public void write(Frame frame, Consumer<Throwable> onDone) {
            written.add(frame);
            if (onDone == null || !completeInline) {
                return;
            }
            Throwable failure = failNext.writeFailure;
            failNext.writeFailure = null;
            onDone.accept(failure);
        }
    }

    private static final class WriteFailure {
        private Throwable writeFailure;
    }
}
