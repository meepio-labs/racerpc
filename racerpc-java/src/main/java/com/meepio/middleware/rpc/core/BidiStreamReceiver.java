package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.serialize.Serializer;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Provider 端流式接收器。消息按到达顺序取出，客户端 CloseSend 后返回 null。
 * 队列满时由服务端发送 STREAM_RST 并结束本次流，避免无限占用内存。
 */
public final class BidiStreamReceiver<T> {

    private static final int DEFAULT_CAPACITY = 64;

    private final Serializer serializer;
    private final Class<T> messageType;
    private final BlockingQueue<byte[]> queue = new LinkedBlockingQueue<byte[]>(DEFAULT_CAPACITY);
    private volatile boolean inputClosed;
    private volatile RpcException failure;

    BidiStreamReceiver(Serializer serializer, Class<T> messageType) {
        if (serializer == null || messageType == null) {
            throw new IllegalArgumentException("stream receiver requires serializer and message type");
        }
        this.serializer = serializer;
        this.messageType = messageType;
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
            if (failed != null) {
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
                try {
                    return serializer.deserialize(body, messageType);
                } catch (RuntimeException e) {
                    throw new RpcException(RpcErrorCode.SERIALIZE, "bidi message decode failed", e);
                }
            }
            if (inputClosed && queue.isEmpty()) {
                failed = failure;
                if (failed != null) {
                    throw failed;
                }
                return null;
            }
        }
    }

    /** 当前是否已收到客户端 CloseSend 或流终止信号。 */
    public boolean isInputClosed() {
        return inputClosed;
    }

    boolean offer(byte[] body) {
        return !inputClosed && queue.offer(body);
    }

    void endInput() {
        inputClosed = true;
    }

    void fail(RpcException error) {
        failure = error;
        inputClosed = true;
        queue.clear();
    }
}
