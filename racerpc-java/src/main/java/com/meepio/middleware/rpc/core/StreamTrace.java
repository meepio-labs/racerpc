package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.observation.TraceSpan;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 一条流会话的 Span 生命周期。STREAM_OPEN 时创建，流终止时一次性关闭。
 * <p>
 * 流式调用按“一条流一个 Span”采集，STREAM_DATA 只累加计数，避免每帧都触发
 * 追踪后端上报。end 可以在读写线程、超时线程或业务线程调用，重复调用只生效一次。
 */
final class StreamTrace {

    private static final Logger log = LoggerFactory.getLogger(StreamTrace.class);

    private final TraceSpan span;
    private final AtomicBoolean ended = new AtomicBoolean();
    private final AtomicLong dataFrames = new AtomicLong();

    StreamTrace(TraceSpan span) {
        this.span = span;
    }

    /** 记录一个 STREAM_DATA 帧；不触发追踪后端 IO。 */
    void onDataFrame() {
        if (span != null) {
            dataFrames.incrementAndGet();
        }
    }

    /**
     * 结束 Span。error 为 null 表示流正常关闭。追踪实现自身抛错时只记日志，
     * 不影响流的终态与业务回调。
     */
    void end(Throwable error) {
        if (span == null || !ended.compareAndSet(false, true)) {
            return;
        }
        try {
            span.tag("stream", "true");
            span.tag("streamDataFrames", Long.toString(dataFrames.get()));
            if (error != null) {
                span.record(error);
            }
            span.close();
        } catch (RuntimeException failed) {
            log.warn("trace provider stream span end failed", failed);
        }
    }

    boolean isEnded() {
        return ended.get();
    }
}
