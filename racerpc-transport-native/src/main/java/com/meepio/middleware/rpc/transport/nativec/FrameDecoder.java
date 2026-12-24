package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.DefaultFrameCodec;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameCodec;
import com.meepio.middleware.rpc.protocol.FrameProtocolException;
import com.meepio.middleware.rpc.protocol.UnknownFrameTypeListener;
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

    /**
     * 未知帧类型的统一处理：跳过并告警，连接继续可用。
     * 只在滚动升级、对端版本更新时触发，正常流量不会走到这里。
     */
    public static final UnknownFrameTypeListener UNKNOWN_FRAME_WARN = (code, bodyLength, attachLength) ->
            log.warn("ignoring unknown RACE frame type {} (bodyLength={}, attachLength={})",
                    code, bodyLength, attachLength);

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
