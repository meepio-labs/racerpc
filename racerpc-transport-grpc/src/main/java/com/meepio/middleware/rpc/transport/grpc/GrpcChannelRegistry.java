package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;

/**
 * gRPC 服务端 requestId -> GrpcResponseWriter 映射。
 * 与自研栈 ServerChannelRegistry 等价：上层 RpcServer 通过 sendBackHook 回写响应帧时，
 * 按 requestId 精确取回对应 gRPC call 的 writer 写出，避免串写。
 * <p>
 * 同时充当 RpcServer.setSendBackHook 注入的 Consumer：把上层回写的 Frame 路由到 writer。
 */
public class GrpcChannelRegistry implements Consumer<Frame> {

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(GrpcChannelRegistry.class);

    private final ConcurrentMap<Long, GrpcFrameService.GrpcResponseWriter> WRITER =
            new ConcurrentHashMap<Long, GrpcFrameService.GrpcResponseWriter>();

    public void register(long requestId, GrpcFrameService.GrpcResponseWriter writer) {
        WRITER.put(requestId, writer);
    }

    public GrpcFrameService.GrpcResponseWriter get(long requestId) {
        return WRITER.get(requestId);
    }

    public void remove(long requestId) {
        WRITER.remove(requestId);
    }

    void remove(long requestId, GrpcFrameService.GrpcResponseWriter writer) {
        WRITER.remove(requestId, writer);
    }

    /**
     * 作为 RpcServer.sendBackHook 注入：把上层回写的 Frame 按 requestId 路由到 writer，
     * 等价于自研栈 NativeResponseWriter。
     */
    @Override
    public void accept(Frame frame) {
        if (frame.getReplyWriter() != null) {
            frame.getReplyWriter().accept(frame);
            return;
        }
        GrpcFrameService.GrpcResponseWriter w = WRITER.get(frame.getRequestId());
        if (log.isDebugEnabled()) {
            log.debug("grpc sendBack: type={}, reqId={}, writerFound={}",
                    frame.getFrameType(), frame.getRequestId(), w != null);
        }
        if (w == null) {
            return;
        }
        write(w, frame);
    }

    static void write(GrpcFrameService.GrpcResponseWriter w, Frame frame) {
        FrameType t = frame.getFrameType();
        if (t == FrameType.RESPONSE) {
            w.write(frame);
            w.closeOk();
        } else if (t == FrameType.STREAM_DATA) {
            w.write(frame);
        } else if (t == FrameType.STREAM_CLOSE) {
            w.write(frame);
            w.closeOk();
        } else if (t == FrameType.STREAM_RST) {
            w.write(frame);
            w.closeError(new RuntimeException(frame.getAttachment("error") != null
                    ? frame.getAttachment("error") : "stream reset"));
        }
    }
}
