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

    public ServerFrameHandler(Consumer<Frame> onFrame, Consumer<Frame> sendBackHook) {
        this.onFrame = onFrame;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Frame frame) throws Exception {
        frame.setReplyWriter(ctx.channel()::writeAndFlush);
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
