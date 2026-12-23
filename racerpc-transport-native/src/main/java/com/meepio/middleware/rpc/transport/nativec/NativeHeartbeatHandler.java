package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Each channel owns its probe ID and timeout. Only its event loop touches this state. */
final class NativeHeartbeatHandler extends ChannelInboundHandlerAdapter {
    private static final Logger log = LoggerFactory.getLogger(NativeHeartbeatHandler.class);
    private final long timeoutMillis;
    private long requestId;
    private ScheduledFuture<?> deadline;

    NativeHeartbeatHandler(long timeoutMillis) {
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object event) throws Exception {
        if (timeoutMillis > 0 && event instanceof IdleStateEvent
                && ((IdleStateEvent) event).state() == IdleState.READER_IDLE) {
            if (deadline == null) {
                deadline = ctx.executor().schedule(() -> {
                    log.warn("RACE heartbeat timeout for {} reqId={}", ctx.channel(), requestId);
                    ctx.close();
                }, timeoutMillis, TimeUnit.MILLISECONDS);
                send(ctx, FrameType.HEARTBEAT_PING, ++requestId);
            }
            return;
        }
        super.userEventTriggered(ctx, event);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object message) throws Exception {
        Frame frame = (Frame) message;
        if (frame.getFrameType() == FrameType.HEARTBEAT_PING) {
            send(ctx, FrameType.HEARTBEAT_PONG, frame.getRequestId());
        } else if (frame.getFrameType() == FrameType.HEARTBEAT_PONG) {
            if (deadline != null && frame.getRequestId() == requestId) {
                cancelDeadline();
            }
        } else {
            ctx.fireChannelRead(message);
        }
    }

    private static void send(ChannelHandlerContext ctx, FrameType type, long id) {
        ctx.writeAndFlush(new Frame().setFrameType(type).setRequestId(id))
                .addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
    }

    private void cancelDeadline() {
        if (deadline != null) {
            deadline.cancel(false);
            deadline = null;
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        cancelDeadline();
        super.channelInactive(ctx);
    }
}
