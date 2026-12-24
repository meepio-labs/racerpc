package com.meepio.middleware.rpc.protocol;

/**
 * 未知帧类型回调。
 * <p>
 * 滚动升级期间，新版本对端可能发出当前版本尚未定义的帧类型。解码器按头部长度跳过整帧、
 * 保持连接可用，并通过该回调交给接入方记录日志或埋点。回调在 IO 线程上执行，
 * 实现不应阻塞或抛出异常。
 */
public interface UnknownFrameTypeListener {

    /**
     * @param code       帧类型原始字节值，未做符号扩展
     * @param bodyLength 被跳过帧的 body 长度
     * @param attachLength 被跳过帧的附件长度
     */
    void onUnknownFrameType(int code, int bodyLength, int attachLength);
}
