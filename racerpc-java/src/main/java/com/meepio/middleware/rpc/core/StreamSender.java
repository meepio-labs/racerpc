package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.FrameProtocolException;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.DefaultAttachmentsCodec;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.transport.TransportServer;

import java.util.function.Consumer;

/**
 * Provider 端流式推送器。业务方法收到此对象后，调用 send 推送数据分片，
 * 最后 close 表示流结束。异常调用 error 发送 STREAM_RST。
 */
public class StreamSender {

    private final Frame request;
    private final Consumer<Frame> sendBackHook;
    private final com.meepio.middleware.rpc.serialize.Serializer serializer;
    private int sequence = 0;

    public StreamSender(TransportServer server, Consumer<Frame> sendBackHook, int streamId,
                        SerializeType serializeType, ConsistencyLevel cl,
                        com.meepio.middleware.rpc.serialize.Serializer serializer) {
        this(server, sendBackHook, streamId, 0L, serializeType, cl, serializer);
    }

    public StreamSender(TransportServer server, Consumer<Frame> sendBackHook, int streamId,
                        long requestId, SerializeType serializeType, ConsistencyLevel cl,
                        com.meepio.middleware.rpc.serialize.Serializer serializer) {
        this(new Frame().setStreamId(streamId).setRequestId(requestId)
                .setSerializeType(serializeType).setConsistencyLevel(cl), sendBackHook, serializer);
    }

    StreamSender(Frame request, Consumer<Frame> sendBackHook,
                 com.meepio.middleware.rpc.serialize.Serializer serializer) {
        this.request = request;
        this.sendBackHook = sendBackHook;
        this.serializer = serializer;
    }

    public void send(Object data) {
        byte[] body = serializer.serialize(data);
        ProtocolConstants.checkBodyLength(body.length);
        Frame frame = request.response(FrameType.STREAM_DATA)
                .setSequence(++sequence)
                .setBody(body);
        if (sendBackHook != null) {
            sendBackHook.accept(frame);
        }
    }

    public void close() {
        Frame frame = request.response(FrameType.STREAM_CLOSE);
        if (sendBackHook != null) {
            sendBackHook.accept(frame);
        }
    }

    public void error(Throwable cause) {
        if (sendBackHook != null) {
            RpcErrorCode code = cause instanceof RpcException ? ((RpcException) cause).getCode() : RpcErrorCode.UNKNOWN;
            if (cause instanceof FrameProtocolException) code = RpcErrorCode.SERIALIZE;
            String message = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
            sendBackHook.accept(resetFrame(request, code, message));
        }
    }

    static Frame resetFrame(Frame request, RpcErrorCode code, String message) {
        Frame reset = request.response(FrameType.STREAM_RST)
                .addAttachment("errorCode", code.name()).addAttachment("error", message);
        try {
            new DefaultAttachmentsCodec().encode(reset.getAttachments());
        } catch (FrameProtocolException e) {
            reset.addAttachment("error", "error message exceeds RACE attachment limit");
        }
        return reset;
    }
}
