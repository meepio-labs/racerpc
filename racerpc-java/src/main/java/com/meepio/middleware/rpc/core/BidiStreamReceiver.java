package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.serialize.Serializer;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Provider 端流式接收器。消息按到达顺序取出，客户端 CloseSend 后返回 null。
 * 条数或缓存字节超限时由服务端发送 STREAM_RST 并结束本次流，避免无限占用内存。
 */
public final class BidiStreamReceiver<T> {

    public static final int DEFAULT_QUEUE_CAPACITY = 64;
    /** 单条流未读消息的缓存字节上限，避免 64 条 10 MiB 大帧把堆撑爆。 */
    public static final long DEFAULT_MAX_QUEUED_BYTES = 32L * 1024 * 1024;

    /** offer 结果，区分条数溢出和字节溢出，便于回不同的日志与错误文案。 */
    public enum OfferResult {
        ACCEPTED, QUEUE_FULL, BUFFER_FULL, CLOSED
    }

    private final Serializer serializer;
    private final Class<T> messageType;
    private final BlockingQueue<byte[]> queue;
    private final long maxQueuedBytes;
    private final AtomicLong queuedBytes = new AtomicLong();
    private volatile boolean inputClosed;
    private volatile RpcException failure;
    private volatile boolean drainQueueBeforeFailure;

    BidiStreamReceiver(Serializer serializer, Class<T> messageType) {
        this(serializer, messageType, DEFAULT_QUEUE_CAPACITY, DEFAULT_MAX_QUEUED_BYTES);
    }

    BidiStreamReceiver(Serializer serializer, Class<T> messageType, int queueCapacity) {
        this(serializer, messageType, queueCapacity, DEFAULT_MAX_QUEUED_BYTES);
    }

    BidiStreamReceiver(Serializer serializer, Class<T> messageType, int queueCapacity,
                       long maxQueuedBytes) {
        if (serializer == null || messageType == null) {
            throw new IllegalArgumentException("stream receiver requires serializer and message type");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("stream receiver queue capacity must be positive");
        }
        if (maxQueuedBytes <= 0) {
            throw new IllegalArgumentException("stream receiver buffer bytes must be positive");
        }
        this.serializer = serializer;
        this.messageType = messageType;
        this.queue = new LinkedBlockingQueue<byte[]>(queueCapacity);
        this.maxQueuedBytes = maxQueuedBytes;
    }

    /** 阻塞收取一条消息。客户端发送结束时返回 null。 */
    public T receive() throws RpcException {
        return receive(0L);
    }

    /**
     * 收取一条消息。timeoutMillis 为 0 时一直等待，正数表示最长等待时间。
     * 客户端发送结束时返回 null，超时或流异常时抛出 {@link RpcException}。
     */
    public T receive(long timeoutMillis) throws RpcException {
        long deadline = timeoutMillis > 0
                ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis) : 0L;
        while (true) {
            RpcException failed = failure;
            if (failed != null && !drainQueueBeforeFailure) {
                throw failed;
            }
            long waitMillis = 100L;
            if (deadline > 0) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new RpcException(RpcErrorCode.TIMEOUT,
                            "bidi receive timeout after " + timeoutMillis + "ms");
                }
                waitMillis = Math.min(waitMillis, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
            }
            byte[] body;
            try {
                body = queue.poll(waitMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RpcException(RpcErrorCode.NETWORK, "interrupted while waiting for stream data", e);
            }
            if (body != null) {
                queuedBytes.addAndGet(-body.length);
                try {
                    return serializer.deserialize(body, messageType);
                } catch (RuntimeException e) {
                    throw new RpcException(RpcErrorCode.SERIALIZE, "bidi message decode failed", e);
                }
            }
            failed = failure;
            if (failed != null) {
                throw failed;
            }
            if (inputClosed && queue.isEmpty()) {
                return null;
            }
        }
    }

    /** 当前是否已收到客户端 CloseSend 或流终止信号。 */
    public boolean isInputClosed() {
        return inputClosed;
    }

    OfferResult offer(byte[] body) {
        if (inputClosed) {
            return OfferResult.CLOSED;
        }
        int size = body == null ? 0 : body.length;
        if (queuedBytes.addAndGet(size) > maxQueuedBytes) {
            queuedBytes.addAndGet(-size);
            return OfferResult.BUFFER_FULL;
        }
        if (!queue.offer(body)) {
            queuedBytes.addAndGet(-size);
            return OfferResult.QUEUE_FULL;
        }
        return OfferResult.ACCEPTED;
    }

    void endInput() {
        inputClosed = true;
    }

    void fail(RpcException error) {
        fail(error, false);
    }

    void failAfterDrain(RpcException error) {
        fail(error, true);
    }

    private void fail(RpcException error, boolean drainQueue) {
        drainQueueBeforeFailure = drainQueue;
        failure = error;
        inputClosed = true;
    }
}
