package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.DefaultFrameCodec;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameCodec;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Frame -> ByteBuf 出站编码。
 */
public class FrameEncoder extends MessageToByteEncoder<Frame> {

    private static final Logger log = LoggerFactory.getLogger(FrameEncoder.class);

    private final FrameCodec codec;

    public FrameEncoder() {
        this(new DefaultFrameCodec());
    }

    public FrameEncoder(FrameCodec codec) {
        this.codec = codec;
    }

    @Override
    protected void encode(ChannelHandlerContext ctx, Frame frame, ByteBuf out) throws Exception {
        codec.encode(frame, out);
        log.debug("NETTY OUT {} {}", ctx.channel(), frame);
    }
}
