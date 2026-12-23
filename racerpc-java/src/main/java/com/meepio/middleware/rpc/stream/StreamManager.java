package com.meepio.middleware.rpc.stream;

/**
 * 流式管理 SPI。按 streamId 管理流生命周期与背压。
 * <p>
 * 实现需保证：
 * - registerStream 返回的 streamId 在单 Transport 内唯一
 * - onData/onComplete/onError 回调按 sequence 顺序触发
 * - 背压：接收方按窗口 ACK，发送方超窗口暂停（首版简化为固定窗口）
 */
public interface StreamManager {

    /** 注册一个流，返回 streamId */
    int registerStream(StreamHandler handler);

    StreamHandler get(int streamId);

    void remove(int streamId);

    /** 背压：通知对端当前可接收窗口（首版简化，预留扩展） */
    void updateWindow(int streamId, int windowSize);
}
