package com.meepio.middleware.rpc.stream;

/**
 * 流式数据处理器。Provider/Consumer 共用：注册一个流后，数据分片、完成、异常
 * 都回调到对应 handler。
 */
public interface StreamHandler {

    /** 接收到数据分片 */
    void onData(int sequence, byte[] data);

    /** 流正常结束 */
    void onComplete();

    /** 流异常取消 */
    void onError(Throwable cause);

    /** 流建立 */
    void onOpen(int streamId);
}
