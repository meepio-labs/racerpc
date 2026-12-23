package com.meepio.middleware.rpc.stream;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 默认 StreamManager 实现：streamId -> handler 的并发映射。
 * 背压首版简化为固定窗口（预留 updateWindow 扩展点，当前 no-op）。
 */
public class DefaultStreamManager implements StreamManager {

    private final ConcurrentMap<Integer, StreamHandler> streams = new ConcurrentHashMap<Integer, StreamHandler>();
    private final AtomicInteger streamSeq = new AtomicInteger(1);

    @Override
    public int registerStream(StreamHandler handler) {
        int id = streamSeq.getAndIncrement();
        streams.put(id, handler);
        handler.onOpen(id);
        return id;
    }

    @Override
    public StreamHandler get(int streamId) {
        return streams.get(streamId);
    }

    @Override
    public void remove(int streamId) {
        streams.remove(streamId);
    }

    @Override
    public void updateWindow(int streamId, int windowSize) {
        // 首版简化：固定窗口，背压 no-op。后续批次实现动态窗口与 ACK。
    }
}
