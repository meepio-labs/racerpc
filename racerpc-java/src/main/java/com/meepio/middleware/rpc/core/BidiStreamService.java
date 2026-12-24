package com.meepio.middleware.rpc.core;

/**
 * 双向流与 client-streaming 服务接口。业务在 {@link #handle} 内循环调用
 * {@link BidiStreamReceiver#receive(long)} 收取客户端消息，用 {@link StreamSender}
 * 回推结果。客户端发送 STREAM_CLOSE 后 receive 返回 null，业务结束循环即可，
 * 正常返回后框架会自动关闭 sender。
 */
public interface BidiStreamService<Req, Resp> {

    /** 为入站 STREAM_DATA 创建空消息实例，服务端用它确定反序列化类型。 */
    Req newClientMessage();

    /** 处理一次流。receiver 收取客户端消息，sender 回推。 */
    void handle(BidiStreamReceiver<Req> receiver, StreamSender sender) throws Exception;
}
