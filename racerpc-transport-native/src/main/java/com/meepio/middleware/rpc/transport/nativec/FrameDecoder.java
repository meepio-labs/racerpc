package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.DefaultFrameCodec;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameCodec;
import com.meepio.middleware.rpc.protocol.FrameProtocolException;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * ByteBuf -> Frame 入站解码，处理半包粘包。
 */
public class FrameDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(FrameDecoder.class);

    private final FrameCodec codec;
    private boolean failed;

    public FrameDecoder() {
        this(new DefaultFrameCodec());
    }

    public FrameDecoder(FrameCodec codec) {
        this.codec = codec;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        if (failed) {
            in.skipBytes(in.readableBytes());
            return;
        }
        try {
            Frame frame = codec.decode(in);
            if (frame != null) {
                out.add(frame);
                log.debug("NETTY IN {} {}", ctx.channel(), frame);
            }
        } catch (FrameProtocolException e) {
            failed = true;
            in.skipBytes(in.readableBytes());
            log.warn("Closing RACE connection from {}: {}", ctx.channel().remoteAddress(), e.getMessage());
            ctx.close();
        }
    }
}
