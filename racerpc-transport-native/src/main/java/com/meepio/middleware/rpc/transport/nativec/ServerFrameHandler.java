package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Consumer;

/** 将当前连接的回写通道绑定到入站帧。 */
public class ServerFrameHandler extends SimpleChannelInboundHandler<Frame> {

    private static final Logger log = LoggerFactory.getLogger(ServerFrameHandler.class);

    private final Consumer<Frame> onFrame;
    private NativeReplyChannel replyChannel;

    public ServerFrameHandler(Consumer<Frame> onFrame, Consumer<Frame> sendBackHook) {
        this.onFrame = onFrame;
    }

    /** 每个 handler 实例只服务一条连接，可以安全缓存同一个回写通道。 */
    private NativeReplyChannel replyChannel(io.netty.channel.Channel channel) {
        if (replyChannel != null) {
            return replyChannel;
        }
        replyChannel = new NativeReplyChannel(channel);
        return replyChannel;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Frame frame) throws Exception {
        NativeReplyChannel reply = replyChannel(ctx.channel());
        frame.setReplyWriter(reply::accept).setReplyChannel(reply);
        if (onFrame != null) {
            onFrame.accept(frame.setInboundConnection(ctx.channel()).setInboundProtocol("native"));
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        log.error("server channel exception", cause);
        ctx.close();
    }
}
