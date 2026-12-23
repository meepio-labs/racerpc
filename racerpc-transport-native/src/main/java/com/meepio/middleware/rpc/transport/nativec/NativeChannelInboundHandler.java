package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;

/**
 * 入站帧处理器：把 Frame 转交给注册的 Consumer。
 */
public class NativeChannelInboundHandler extends SimpleChannelInboundHandler<Frame> {

    private static final Logger log = LoggerFactory.getLogger(NativeChannelInboundHandler.class);

    private final ConcurrentMap<String, Consumer<Frame>> callbacks;

    public NativeChannelInboundHandler(ConcurrentMap<String, Consumer<Frame>> callbacks) {
        this.callbacks = callbacks;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Frame frame) throws Exception {
        // 客户端入站：通知所有已注册回调（RpcClient 注册的按 requestId 路由 pending future）
        for (Consumer<Frame> cb : callbacks.values()) {
            try { cb.accept(frame); } catch (Exception e) {
                log.warn("frame callback throw", e);
            }
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        log.error("channel exception", cause);
        ctx.close();
    }
}
