package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.protocol.DefaultAttachmentsCodec;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameProtocolException;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.Serializer;
import com.meepio.middleware.rpc.transport.Transport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Java Consumer 的双向流句柄。发送方向以 {@link #closeSend()} 半关闭，随后仍可通过
 * {@link #receive(long)} 读取 Provider 的响应，直到返回 null 或抛出 {@link RpcException}。
 */
public final class BidiStream<T> implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BidiStream.class);
    public static final int DEFAULT_INBOUND_QUEUE_SIZE = 64;
    /** 每条流未读正文的累计字节上限，与 Go / Python / Node.js 的 32 MiB 对齐。 */
    public static final long DEFAULT_INBOUND_BUFFER_BYTES = 32L * 1024 * 1024;

    /** 发送等待出站缓冲可写的默认上限。 */
    public static final long DEFAULT_WRITE_TIMEOUT_MILLIS = 10_000L;

    private final Transport transport;
    private final Serializer serializer;
    private final Class<T> responseType;
    private final int streamId;
    private final long requestId;
    private final SerializeType serializeType;
    private final ConsistencyLevel consistencyLevel;
    private final long writeTimeoutMillis;
    private final Consumer<BidiStream<?>> cleanup;
    private final BlockingQueue<Frame> inbound;
    private final long inboundByteLimit;
    private final AtomicLong inboundBytes = new AtomicLong();
    private final AtomicInteger sequence = new AtomicInteger();
    private final AtomicBoolean sendClosed = new AtomicBoolean();
    private final AtomicBoolean terminal = new AtomicBoolean();
    private final StreamTrace trace;

    private volatile RpcException failure;
    private volatile boolean drainInboundBeforeFailure;
    private volatile ScheduledFuture<?> timeout;

    BidiStream(Transport transport, Serializer serializer, Class<T> responseType,
               int streamId, long requestId, SerializeType serializeType,
               ConsistencyLevel consistencyLevel, long writeTimeoutMillis,
               int inboundQueueSize, long inboundBufferBytes, Consumer<BidiStream<?>> cleanup,
               StreamTrace trace) {
        if (transport == null || serializer == null || responseType == null || cleanup == null) {
            throw new IllegalArgumentException("bidi stream requires transport, serializer, response type and cleanup");
        }
        if (inboundQueueSize <= 0) {
            throw new IllegalArgumentException("bidi receive queue size must be positive");
        }
        if (inboundBufferBytes <= 0) {
            throw new IllegalArgumentException("bidi receive buffer bytes must be positive");
        }
        this.transport = transport;
        this.serializer = serializer;
        this.responseType = responseType;
        this.streamId = streamId;
        this.requestId = requestId;
        this.serializeType = serializeType;
        this.consistencyLevel = consistencyLevel;
        this.writeTimeoutMillis = writeTimeoutMillis;
        this.inbound = new LinkedBlockingQueue<Frame>(inboundQueueSize);
        this.inboundByteLimit = inboundBufferBytes;
        this.cleanup = cleanup;
        this.trace = trace == null ? new StreamTrace(null) : trace;
    }

    /**
     * 发送一条消息。发送方向关闭或流已终止时抛出 {@link RpcErrorCode#BAD_REQUEST}。
     */
    public synchronized void send(Object message) {
        if (message == null) {
            throw new IllegalArgumentException("bidi message must not be null");
        }
        ensureWritable();
        Frame frame = newFrame(FrameType.STREAM_DATA)
                .setSequence(sequence.incrementAndGet())
                .setBody(serializer.serialize(message));
        ProtocolConstants.checkBodyLength(frame.getBody().length);
        awaitWritable();
        sendFrame(frame);
    }

    /** 关闭发送方向。调用后仍可继续 receive，发往 Provider 的后续数据会被拒绝。 */
    public synchronized void closeSend() {
        if (terminal.get() || !sendClosed.compareAndSet(false, true)) {
            return;
        }
        sendFrame(newFrame(FrameType.STREAM_CLOSE));
    }

    /** 阻塞读取一条响应。正常结束时返回 null。 */
    public T receive() {
        return receive(0L);
    }

    /**
     * 阻塞读取一条响应。timeoutMillis 为 0 时一直等待，正数表示单次 receive 的最长等待时间。
     * 正常结束时返回 null，流级超时、RST、连接断开或反序列化失败时抛出 {@link RpcException}。
     */
    public T receive(long timeoutMillis) {
        long deadline = timeoutMillis > 0
                ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis) : 0L;
        while (true) {
            RpcException failed = failure;
            if (failed != null && !drainInboundBeforeFailure) {
                throw failed;
            }
            long waitMillis = 100L;
            if (deadline > 0) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new RpcException(RpcErrorCode.TIMEOUT,
                            "bidi receive timeout after " + timeoutMillis + "ms");
                }
                waitMillis = Math.min(100L, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
            }
            Frame frame;
            try {
                frame = inbound.poll(waitMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RpcException(RpcErrorCode.NETWORK, "interrupted while waiting for bidi data", e);
            }
            if (frame != null) {
                releaseInbound(inboundSize(frame));
                switch (frame.getFrameType()) {
                    case STREAM_DATA:
                        try {
                            return serializer.deserialize(frame.getBody(), responseType);
                        } catch (RuntimeException decodeFailure) {
                            RpcException error = new RpcException(RpcErrorCode.SERIALIZE,
                                    "bidi response decode failed", decodeFailure);
                            fail(error, true);
                            throw error;
                        }
                    case STREAM_CLOSE:
                        return null;
                    case STREAM_RST:
                        throw resetError(frame);
                    default:
                        break;
                }
            }
            failed = failure;
            if (failed != null) {
                throw failed;
            }
            if (terminal.get() && inbound.isEmpty()) {
                return null;
            }
        }
    }

    /** 中止整条流，并通知 Provider 释放对应的处理会话。 */
    @Override
    public void close() {
        fail(new RpcException(RpcErrorCode.BAD_REQUEST, "bidi stream closed by client"), true);
    }

    public boolean isClosed() {
        return terminal.get();
    }

    public int getStreamId() {
        return streamId;
    }

    void onInboundFrame(Frame frame) {
        FrameType type = frame.getFrameType();
        if (type != FrameType.STREAM_DATA && type != FrameType.STREAM_CLOSE && type != FrameType.STREAM_RST) {
            return;
        }
        if (terminal.get()) {
            return;
        }
        long inboundSize = inboundSize(frame);
        if (!reserveInbound(inboundSize)) {
            failAfterDrain(new RpcException(RpcErrorCode.LIMIT, "bidi receive buffer full"), true);
            return;
        }
        if (type == FrameType.STREAM_CLOSE) {
            terminate(null);
        } else if (type == FrameType.STREAM_RST) {
            terminate(resetError(frame));
        } else {
            trace.onDataFrame();
        }
        if (!inbound.offer(frame)) {
            releaseInbound(inboundSize);
            if (type == FrameType.STREAM_DATA) {
                failAfterDrain(new RpcException(RpcErrorCode.LIMIT, "bidi receive queue full"), true);
                return;
            }
            // 终止帧必须对调用方可见，丢弃尚未消费的数据以保留最终状态。
            inbound.clear();
            inboundBytes.set(0L);
            inbound.offer(frame);
        }
    }

    void onDisconnected(RpcException error) {
        fail(error, false);
    }

    void setTimeout(ScheduledFuture<?> timeout) {
        this.timeout = timeout;
        if (terminal.get()) {
            timeout.cancel(false);
        }
    }

    private synchronized void ensureWritable() {
        RpcException failed = failure;
        if (failed != null) {
            throw failed;
        }
        if (sendClosed.get()) {
            throw new RpcException(RpcErrorCode.BAD_REQUEST, "bidi send direction already closed");
        }
        if (terminal.get()) {
            throw new RpcException(RpcErrorCode.BAD_REQUEST, "bidi stream already closed");
        }
    }

    private Frame newFrame(FrameType type) {
        return new Frame()
                .setFrameType(type)
                .setSerializeType(serializeType)
                .setConsistencyLevel(consistencyLevel)
                .setStreamId(streamId)
                .setRequestId(requestId);
    }

    private void sendFrame(Frame frame) {
        try {
            transport.send(frame, cause -> fail(writeError(cause), false));
        } catch (RuntimeException cause) {
            fail(writeError(cause), false);
        }
    }

    /** 对端读得慢时先在本地等待出站缓冲，超过上限则结束整条流并回 LIMIT。 */
    private void awaitWritable() {
        if (!transport.isActive()) {
            RpcException error = new RpcException(RpcErrorCode.NETWORK, "bidi connection closed");
            fail(error, false);
            throw error;
        }
        try {
            if (transport.awaitWritable(writeTimeoutMillis)) {
                return;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            RpcException error = new RpcException(RpcErrorCode.NETWORK,
                    "interrupted while waiting for bidi write buffer", interrupted);
            fail(error, true);
            throw error;
        }
        RpcException error = new RpcException(RpcErrorCode.LIMIT,
                "bidi send buffer full after " + writeTimeoutMillis + "ms");
        fail(error, true);
        throw error;
    }

    private RpcException writeError(Throwable cause) {
        for (Throwable current = cause; current != null; current = current.getCause()) {
            if (current instanceof FrameProtocolException) {
                return new RpcException(RpcErrorCode.SERIALIZE, current.getMessage(), cause);
            }
        }
        return new RpcException(RpcErrorCode.NETWORK, "bidi send failed", cause);
    }

    synchronized void fail(RpcException error, boolean resetProvider) {
        fail(error, resetProvider, false);
    }

    private synchronized void failAfterDrain(RpcException error, boolean resetProvider) {
        fail(error, resetProvider, true);
    }

    private synchronized void fail(RpcException error, boolean resetProvider, boolean drainInbound) {
        if (!terminal.compareAndSet(false, true)) {
            if (failure == null && inbound.isEmpty()) {
                drainInboundBeforeFailure = drainInbound;
                failure = error;
            }
            return;
        }
        drainInboundBeforeFailure = drainInbound;
        failure = error;
        if (!drainInbound) {
            inbound.clear();
            inboundBytes.set(0L);
        }
        cancelTimeout();
        trace.end(error);
        cleanup.accept(this);
        if (resetProvider) {
            sendReset(error);
        }
    }

    private void terminate(Throwable error) {
        if (terminal.compareAndSet(false, true)) {
            cancelTimeout();
            trace.end(error);
            cleanup.accept(this);
        }
    }

    private static long inboundSize(Frame frame) {
        if (frame.getFrameType() != FrameType.STREAM_DATA || frame.getBody() == null) {
            return 0L;
        }
        return frame.getBody().length;
    }

    private boolean reserveInbound(long size) {
        if (size <= 0) {
            return true;
        }
        long next = inboundBytes.addAndGet(size);
        if (next <= inboundByteLimit) {
            return true;
        }
        inboundBytes.addAndGet(-size);
        return false;
    }

    private void releaseInbound(long size) {
        if (size > 0) {
            inboundBytes.updateAndGet(current -> Math.max(0L, current - size));
        }
    }

    private void cancelTimeout() {
        ScheduledFuture<?> scheduled = timeout;
        if (scheduled != null) {
            scheduled.cancel(false);
        }
    }

    private RpcException resetError(Frame frame) {
        String message = frame.getAttachment("error");
        return new RpcException(RpcErrorCode.fromWire(frame.getAttachment("errorCode")),
                message == null || message.isEmpty() ? "bidi stream reset" : message);
    }

    private void sendReset(RpcException error) {
        Frame reset = newFrame(FrameType.STREAM_RST)
                .addAttachment("errorCode", error.getCode().name())
                .addAttachment("error", error.getMessage() == null
                        ? error.getCode().name() : error.getMessage());
        try {
            new DefaultAttachmentsCodec().encode(reset.getAttachments());
        } catch (FrameProtocolException tooLarge) {
            reset.addAttachment("error", "error message exceeds RACE attachment limit");
        }
        try {
            transport.send(reset, cause -> log.debug("bidi reset write failed, streamId={}", streamId, cause));
        } catch (RuntimeException cause) {
            log.debug("bidi reset write failed, streamId={}", streamId, cause);
        }
    }
}
