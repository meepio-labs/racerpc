package com.meepio.middleware.rpc.core;

/**
 * server-streaming 服务接口。业务实现此接口，handle 内通过 sender 推送多条结果，
 * 正常返回后框架自动结束流；也可以提前调用 sender.close()。
 */
public interface StreamService<Req, Resp> {
    void handle(Req request, StreamSender sender) throws Exception;
}
