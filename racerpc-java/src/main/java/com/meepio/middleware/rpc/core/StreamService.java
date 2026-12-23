package com.meepio.middleware.rpc.core;

/**
 * server-streaming 服务接口。业务实现此接口，handle 内通过 sender 推送多条结果，
 * 最后 sender.close() 结束流。
 */
public interface StreamService<Req, Resp> {
    void handle(Req request, StreamSender sender) throws Exception;
}
