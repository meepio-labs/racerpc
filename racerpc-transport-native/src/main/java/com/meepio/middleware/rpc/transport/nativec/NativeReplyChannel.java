package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.ReplyChannel;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.util.AttributeKey;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Netty 服务端连接的写通道：暴露可写水位与写完成结果，供流式发送背压使用。
 * 可写状态由 {@link WritabilitySignalHandler} 唤醒，避免轮询等待。
 */
final class NativeReplyChannel implements ReplyChannel {

    static final AttributeKey<WritabilityMonitor> MONITOR =
            AttributeKey.valueOf("racerpc.reply.writability");

    private final Channel channel;

    NativeReplyChannel(Channel channel) {
        this.channel = channel;
    }

    @Override
    public boolean isWritable() {
        return channel.isActive() && channel.isWritable();
    }

    @Override
    public boolean isActive() {
        return channel.isActive();
    }

    @Override
    public boolean awaitWritable(long timeoutMillis) throws InterruptedException {
        if (isWritable()) {
            return true;
        }
        if (timeoutMillis <= 0) {
            return false;
        }
        WritabilityMonitor monitor = channel.attr(MONITOR).get();
        if (monitor == null) {
            return pollWritable(timeoutMillis);
        }
        return monitor.await(timeoutMillis, this);
    }

    @Override
    public void write(Frame frame, Consumer<Throwable> onDone) {
        ChannelFuture future = channel.writeAndFlush(frame);
        if (onDone == null) {
            return;
        }
        future.addListener(done -> {
            if (done.isSuccess()) {
                onDone.accept(null);
            } else {
                onDone.accept(done.cause());
            }
        });
    }

    private boolean pollWritable(long timeoutMillis) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!isWritable()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return false;
            }
            Thread.sleep(Math.min(2L, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining))));
        }
        return true;
    }

    /** 把 Netty 的可写水位变化与连接关闭转换成等待方可以感知的信号。 */
    static final class WritabilityMonitor {
        private final Object lock = new Object();
        private boolean closed;

        void signal() {
            synchronized (lock) {
                lock.notifyAll();
            }
        }

        void close() {
            synchronized (lock) {
                closed = true;
                lock.notifyAll();
            }
        }

        boolean await(long timeoutMillis, NativeReplyChannel channel) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            synchronized (lock) {
                while (!channel.isWritable()) {
                    if (closed) {
                        return false;
                    }
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        return false;
                    }
                    lock.wait(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
                }
                return true;
            }
        }
    }
}
