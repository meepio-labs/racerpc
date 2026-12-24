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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Provider 端流式推送器。业务方法收到此对象后，调用 send 推送数据分片，
 * close 表示流结束；handler 正常返回时框架也会自动调用 close。
 * 异常调用 error 发送 STREAM_RST。close 与 error 只会生效一次。
 */
public class StreamSender {

    private final Frame request;
    private final Consumer<Frame> sendBackHook;
    private final com.meepio.middleware.rpc.serialize.Serializer serializer;
    private final AtomicInteger sequence = new AtomicInteger();
    private final AtomicBoolean terminal = new AtomicBoolean();
    private final AtomicBoolean cancelled = new AtomicBoolean();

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

    public synchronized void send(Object data) {
        if (cancelled.get()) {
            throw new RpcException(RpcErrorCode.BAD_REQUEST, "stream cancelled by client");
        }
        if (terminal.get()) {
            throw new RpcException(RpcErrorCode.BAD_REQUEST, "stream already closed");
        }
        byte[] body = serializer.serialize(data);
        ProtocolConstants.checkBodyLength(body.length);
        Frame frame = request.response(FrameType.STREAM_DATA)
                .setSequence(sequence.incrementAndGet())
                .setBody(body);
        if (sendBackHook != null) {
            sendBackHook.accept(frame);
        }
    }

    public synchronized void close() {
        if (!terminal.compareAndSet(false, true)) {
            return;
        }
        Frame frame = request.response(FrameType.STREAM_CLOSE);
        if (sendBackHook != null) {
            sendBackHook.accept(frame);
        }
    }

    public synchronized void error(Throwable cause) {
        if (!terminal.compareAndSet(false, true)) {
            return;
        }
        if (sendBackHook != null) {
            RpcErrorCode code = cause instanceof RpcException ? ((RpcException) cause).getCode() : RpcErrorCode.UNKNOWN;
            if (cause instanceof FrameProtocolException) code = RpcErrorCode.SERIALIZE;
            String message = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
            sendBackHook.accept(resetFrame(request, code, message));
        }
    }

    /** Provider 已从对端收到 RST 或连接已断开，不再尝试写终止帧。 */
    synchronized void abort() {
        terminal.set(true);
    }

    /** 当前流是否已发送 CLOSE/RST，或已被对端终止。 */
    public boolean isClosed() {
        return terminal.get();
    }

    /** 客户端已用 STREAM_RST 取消本流：后续 send 抛错，close/error 不再写连接。 */
    public void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            abort();
        }
    }

    /** 客户端是否已取消本流，长耗时推送循环可据此提前退出。 */
    public boolean isCancelled() {
        return cancelled.get();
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
