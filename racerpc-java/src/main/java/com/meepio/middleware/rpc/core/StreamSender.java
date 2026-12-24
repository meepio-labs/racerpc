package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.protocol.DefaultAttachmentsCodec;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameProtocolException;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.ReplyChannel;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Provider 端流式推送器。业务方法收到此对象后，调用 send 推送数据分片，
 * close 表示流结束；handler 正常返回时框架也会自动调用 close。
 * 异常调用 error 发送 STREAM_RST。close 与 error 只会生效一次。
 *
 * <p>传输提供 {@link ReplyChannel} 时，send 会先等待出站缓冲降到高水位以下：
 * 等待超过 writeTimeoutMillis 回 LIMIT 并结束流，单流排队字节超过 maxPendingBytes 时立即回 LIMIT，
 * 异步写失败则把流转为 NETWORK 终态。没有该能力的传输保持原有 fire-and-forget 语义。
 */
public class StreamSender {

    private static final Logger log = LoggerFactory.getLogger(StreamSender.class);

    /** 等待出站缓冲可写的默认上限。 */
    public static final long DEFAULT_WRITE_TIMEOUT_MILLIS = 10_000L;

    /** 单条流允许排队等待写出的正文字节默认上限，<=0 关闭该保护。 */
    public static final long DEFAULT_MAX_PENDING_BYTES = 32L * 1024 * 1024;

    private final Frame request;
    private final FrameSink sink;
    private final ReplyChannel replyChannel;
    private final com.meepio.middleware.rpc.serialize.Serializer serializer;
    private final long writeTimeoutMillis;
    private final long maxPendingBytes;
    private final AtomicInteger sequence = new AtomicInteger();
    private final AtomicBoolean terminal = new AtomicBoolean();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicLong pendingBytes = new AtomicLong();
    private final ReentrantLock sendLock = new ReentrantLock();

    private volatile RpcException writeFailure;
    /** 对端取消/连接断开的原因。业务后续 send 直接抛出该错误，便于区分 LIMIT、NETWORK 等场景。 */
    private volatile RpcException closeReason;
    /** 客户端 RST 携带的取消原因，仅用于链路追踪收尾，不改写业务 send 的固定错误消息。 */
    private volatile RpcException traceCancelReason;

    public StreamSender(TransportServer server, Consumer<Frame> sendBackHook, int streamId,
                        SerializeType serializeType, ConsistencyLevel cl,
                        com.meepio.middleware.rpc.serialize.Serializer serializer) {
        this(server, sendBackHook, streamId, 0L, serializeType, cl, serializer);
    }

    public StreamSender(TransportServer server, Consumer<Frame> sendBackHook, int streamId,
                        long requestId, SerializeType serializeType, ConsistencyLevel cl,
                        com.meepio.middleware.rpc.serialize.Serializer serializer) {
        this(new Frame().setStreamId(streamId).setRequestId(requestId)
                .setSerializeType(serializeType).setConsistencyLevel(cl), sendBackHook, serializer);
    }

    StreamSender(Frame request, Consumer<Frame> sendBackHook,
                 com.meepio.middleware.rpc.serialize.Serializer serializer) {
        this(request, sinkOf(sendBackHook), serializer,
                DEFAULT_WRITE_TIMEOUT_MILLIS, DEFAULT_MAX_PENDING_BYTES);
    }

    StreamSender(Frame request, FrameSink sink,
                 com.meepio.middleware.rpc.serialize.Serializer serializer,
                 long writeTimeoutMillis, long maxPendingBytes) {
        this.request = request;
        this.sink = sink;
        this.replyChannel = request.getReplyChannel();
        this.serializer = serializer;
        this.writeTimeoutMillis = writeTimeoutMillis;
        this.maxPendingBytes = maxPendingBytes;
    }

    private static FrameSink sinkOf(Consumer<Frame> sendBackHook) {
        return (frame, onDone) -> {
            if (sendBackHook != null) {
                sendBackHook.accept(frame);
            }
            if (onDone != null) {
                onDone.accept(null);
            }
        };
    }

    public void send(Object data) {
        byte[] body = serializer.serialize(data);
        ProtocolConstants.checkBodyLength(body.length);
        sendLock.lock();
        try {
            ensureOpen();
            if (replyChannel != null) {
                awaitCapacity(body.length);
                ensureOpen();
            }
            Frame frame = request.response(FrameType.STREAM_DATA)
                    .setSequence(sequence.incrementAndGet())
                    .setBody(body);
            if (replyChannel == null) {
                sink.write(frame, null);
                return;
            }
            int length = body.length;
            pendingBytes.addAndGet(length);
            try {
                sink.write(frame, cause -> onWriteDone(length, cause));
            } catch (RuntimeException cause) {
                onWriteDone(length, cause);
                throw new RpcException(RpcErrorCode.NETWORK, "stream write failed", cause);
            }
            RpcException failed = writeFailure;
            if (failed != null) {
                throw failed;
            }
        } finally {
            sendLock.unlock();
        }
    }

    public void close() {
        sendLock.lock();
        try {
            if (!terminal.compareAndSet(false, true)) {
                return;
            }
            writeTerminal(request.response(FrameType.STREAM_CLOSE));
        } finally {
            sendLock.unlock();
        }
    }

    public void error(Throwable cause) {
        sendLock.lock();
        try {
            if (!terminal.compareAndSet(false, true)) {
                return;
            }
            RpcErrorCode code = cause instanceof RpcException
                    ? ((RpcException) cause).getCode() : RpcErrorCode.UNKNOWN;
            if (cause instanceof FrameProtocolException) {
                code = RpcErrorCode.SERIALIZE;
            }
            String message = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
            writeTerminal(resetFrame(request, code, message));
        } finally {
            sendLock.unlock();
        }
    }

    /** Provider 已从对端收到 RST 或连接已断开，不再尝试写终止帧。 */
    synchronized void abort() {
        terminal.set(true);
    }

    /** 与 {@link #abort()} 相同，并记录对端给出的终止原因。 */
    synchronized void abort(RpcException reason) {
        if (reason != null) {
            closeReason = reason;
        }
        abort();
    }

    /** 当前流是否已发送 CLOSE/RST，或已被对端终止、写失败。 */
    public boolean isClosed() {
        return terminal.get();
    }

    /** 客户端已用 STREAM_RST 取消本流：后续 send 抛错，close/error 不再写连接。 */
    public void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            abort();
        }
    }

    /** 客户端已取消本流，并单独记录对端给出的原因，供链路追踪收尾。 */
    void cancel(RpcException reason) {
        if (reason != null) {
            traceCancelReason = reason;
        }
        cancel();
    }

    /** 客户端是否已取消本流，长耗时推送循环可据此提前退出。 */
    public boolean isCancelled() {
        return cancelled.get();
    }

    /** 对端取消或连接断开时记录的原因；正常 close 时为 null。 */
    RpcException getCloseReason() {
        RpcException reason = traceCancelReason;
        return reason != null ? reason : closeReason;
    }

    /** 已写出的 STREAM_DATA 帧数量，供链路追踪记录。 */
    int getDataFrames() {
        return sequence.get();
    }

    /** 当前流已提交但尚未写完的正文总字节数。 */
    public long getPendingBytes() {
        return pendingBytes.get();
    }

    private void ensureOpen() {
        if (cancelled.get()) {
            throw closedReason("stream cancelled by client");
        }
        RpcException failed = writeFailure;
        if (failed != null) {
            throw failed;
        }
        if (terminal.get()) {
            throw closedReason("stream already closed");
        }
    }

    /** 对流已终止的 send 抛出对端原因；没有原因时回落到 BAD_REQUEST。 */
    private RpcException closedReason(String fallbackMessage) {
        RpcException reason = closeReason;
        if (reason != null) {
            return reason;
        }
        return new RpcException(RpcErrorCode.BAD_REQUEST, fallbackMessage);
    }

    /**
     * 写一帧数据前的背压闸门。等待期间不持有对象监视器，异步写完成回调不会被阻塞。
     * 超时或排队字节超限时结束流并回 LIMIT，连接断开时回 NETWORK。
     */
    private void awaitCapacity(int bytes) {
        if (maxPendingBytes > 0 && pendingBytes.get() + bytes > maxPendingBytes) {
            throw failWithLimit("stream pending bytes exceed " + maxPendingBytes);
        }
        if (replyChannel.isWritable()) {
            return;
        }
        if (writeTimeoutMillis <= 0) {
            throw failWithLimit("stream write buffer is full");
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(writeTimeoutMillis);
        while (!replyChannel.isWritable()) {
            if (cancelled.get() || terminal.get()) {
                return;
            }
            if (!replyChannel.isActive()) {
                throw failWithNetwork("stream connection closed");
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw failWithLimit("stream write buffer full after " + writeTimeoutMillis + "ms");
            }
            long slice = Math.min(100L, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
            try {
                replyChannel.awaitWritable(slice);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw failWithNetwork("interrupted while waiting for stream write buffer", interrupted);
            }
        }
    }

    private RpcException failWithLimit(String message) {
        RpcException error = new RpcException(RpcErrorCode.LIMIT, message);
        if (terminal.compareAndSet(false, true)) {
            writeTerminal(resetFrame(request, RpcErrorCode.LIMIT, message));
        }
        return error;
    }

    private RpcException failWithNetwork(String message) {
        return failWithNetwork(message, null);
    }

    private RpcException failWithNetwork(String message, Throwable cause) {
        RpcException error = cause == null
                ? new RpcException(RpcErrorCode.NETWORK, message)
                : new RpcException(RpcErrorCode.NETWORK, message, cause);
        if (terminal.compareAndSet(false, true)) {
            writeFailure = error;
        }
        return error;
    }

    private void onWriteDone(int bytes, Throwable cause) {
        pendingBytes.addAndGet(-bytes);
        if (cause == null) {
            return;
        }
        if (terminal.compareAndSet(false, true)) {
            writeFailure = new RpcException(RpcErrorCode.NETWORK, "stream write failed", cause);
        }
    }

    private void writeTerminal(Frame frame) {
        try {
            sink.write(frame, cause -> {
                if (cause != null) {
                    log.debug("stream terminal frame write failed, streamId={}", request.getStreamId(), cause);
                }
            });
        } catch (RuntimeException cause) {
            log.debug("stream terminal frame write failed, streamId={}", request.getStreamId(), cause);
        }
    }

    static Frame resetFrame(Frame request, RpcErrorCode code, String message) {
        Frame reset = request.response(FrameType.STREAM_RST)
                .addAttachment("errorCode", code.name()).addAttachment("error", message);
        try {
            new DefaultAttachmentsCodec().encode(reset.getAttachments());
        } catch (FrameProtocolException e) {
            reset.addAttachment("error", "error message exceeds RACE attachment limit");
        }
        return reset;
    }
}
