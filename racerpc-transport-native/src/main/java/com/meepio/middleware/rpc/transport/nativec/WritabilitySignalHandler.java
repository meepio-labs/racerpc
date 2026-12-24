package com.meepio.middleware.rpc.transport.nativec;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

/** 把 Netty 出站缓冲可写状态的变化转成 {@link NativeReplyChannel} 的唤醒信号。 */
final class WritabilitySignalHandler extends ChannelInboundHandlerAdapter {

    private final NativeReplyChannel.WritabilityMonitor monitor;

    WritabilitySignalHandler(NativeReplyChannel.WritabilityMonitor monitor) {
        this.monitor = monitor;
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
        monitor.signal();
        super.channelWritabilityChanged(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        monitor.close();
        super.channelInactive(ctx);
    }
}
