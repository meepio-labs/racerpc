package com.meepio.middleware.rpc.protocol;

import io.netty.buffer.ByteBuf;

import java.util.Map;

/**
 * 默认 Frame 编解码实现。
 * <p>
 * 布局（大端，总头 34B）：
 * magic(4) | version(1) | frameType(1) | serializeType(1) | compressType(1)
 * | consistencyLevel(1) | reserved(1) | streamId(4) | requestId(8)
 * | sequence(4) | bodyLength(4) | attachLength(4)
 * | body | attachments
 * <p>
 * v1 发送时 reserved 写 0，接收时忽略；streamId 从偏移 10 开始。
 */
public class DefaultFrameCodec implements FrameCodec {

    private final AttachmentsCodec attachmentsCodec;

    public DefaultFrameCodec() {
        this(new DefaultAttachmentsCodec());
    }

    public DefaultFrameCodec(AttachmentsCodec attachmentsCodec) {
        this.attachmentsCodec = attachmentsCodec;
    }

    @Override
    public void encode(Frame frame, ByteBuf out) {
        byte[] body = frame.getBody() == null ? new byte[0] : frame.getBody();
        checkVersion(frame.getVersion());
        ProtocolConstants.checkBodyLength(body.length);
        byte[] attachments = attachmentsCodec.encode(frame.getAttachments());
        if (attachments == null) {
            throw new FrameProtocolException("attachments codec returned null");
        }
        ProtocolConstants.checkAttachLength(attachments.length);
        if (frame.getFrameType() == null || frame.getSerializeType() == null
                || frame.getCompressType() == null || frame.getConsistencyLevel() == null) {
            throw new FrameProtocolException("missing frame header field");
        }

        out.writeInt(ProtocolConstants.MAGIC);
        out.writeByte(frame.getVersion());
        out.writeByte(frame.getFrameType().code());
        out.writeByte(frame.getSerializeType().code());
        out.writeByte(frame.getCompressType().code());
        out.writeByte(frame.getConsistencyLevel().code());
        out.writeByte(0); // reserved
        out.writeInt(frame.getStreamId());
        out.writeLong(frame.getRequestId());
        out.writeInt(frame.getSequence());
        out.writeInt(body.length);
        out.writeInt(attachments.length);
        if (body.length > 0) {
            out.writeBytes(body);
        }
        if (attachments.length > 0) {
            out.writeBytes(attachments);
        }
    }

    private static void checkVersion(byte version) {
        if (version != ProtocolConstants.VERSION) {
            throw new FrameProtocolException("unsupported RACE version: " + version);
        }
    }

    @Override
    public Frame decode(ByteBuf in) {
        if (in.readableBytes() < ProtocolConstants.HEADER_LENGTH) {
            return null;
        }

        int startReader = in.readerIndex();

        int magic = in.readInt();
        if (magic != ProtocolConstants.MAGIC) {
            // 协议错误：magic 不匹配说明帧边界错乱（前一帧 bodyLength 解析错误或流被污染）。
            // 逐字节扫描找 magic 是错误策略——body 内可能含 0x52414345 字节导致误判、错位、丢帧。
            // 正确做法：抛协议异常，由 Netty 关闭连接，触发上层重连/重试。
            throw new FrameProtocolException(
                    "protocol magic mismatch: expected 0x" + Integer.toHexString(ProtocolConstants.MAGIC)
                            + " but got 0x" + Integer.toHexString(magic));
        }

        byte version = in.readByte();
        checkVersion(version);
        FrameType frameType = FrameType.of(in.readByte());
        SerializeType serializeType = SerializeType.of(in.readByte());
        CompressType compressType = CompressType.of(in.readByte());
        if (compressType != CompressType.NONE) {
            // v1 只传未压缩正文：GZIP/SNAPPY 只是枚举占位，四端都没有解压实现。
            // 放行会让压缩字节进入反序列化，报出的错误与真实原因无关。
            throw new FrameProtocolException("unsupported RACE compressType: " + compressType
                    + ", v1 only transports uncompressed bodies");
        }
        ConsistencyLevel consistencyLevel = ConsistencyLevel.of(in.readByte());
        in.readByte(); // reserved
        int streamId = in.readInt();
        long requestId = in.readLong();
        int sequence = in.readInt();
        int bodyLength = in.readInt();
        int attachLength = in.readInt();

        ProtocolConstants.checkBodyLength(bodyLength);
        ProtocolConstants.checkAttachLength(attachLength);
        if (in.readableBytes() < (long) bodyLength + attachLength) {
            // 半包，回退读指针等待更多数据（此时 header 34B 已读，readableBytes 即剩余 body+attach）
            in.readerIndex(startReader);
            return null;
        }

        byte[] body = new byte[bodyLength];
        if (bodyLength > 0) {
            in.readBytes(body);
        }
        byte[] attachments = new byte[attachLength];
        if (attachLength > 0) {
            in.readBytes(attachments);
        }
        Map<String, String> attachMap = attachmentsCodec.decode(attachments);

        return new Frame()
                .setVersion(version)
                .setFrameType(frameType)
                .setSerializeType(serializeType)
                .setCompressType(compressType)
                .setConsistencyLevel(consistencyLevel)
                .setStreamId(streamId)
                .setRequestId(requestId)
                .setSequence(sequence)
                .setBody(body)
                .setAttachments(attachMap);
    }
}
