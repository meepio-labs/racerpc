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
 * <p>
 * compressType 描述 body 在线路上的编码方式，attachments 始终明文。encode 侧按
 * {@link CompressionConfig} 的阈值决定是否压缩，压缩无收益时回退 NONE；decode 侧按头部
 * 标识解压并限制解压后大小。Frame 对象内的 body 在解码后始终是明文。
 * <p>
 * 向前兼容：decode 遇到当前版本未定义的 frameType 时按头部长度跳过整帧并回调
 * {@link UnknownFrameTypeListener}，连接继续可用，避免滚动升级期间新旧版本互相断连。
 * magic、版本、长度、压缩算法非法仍视为协议污染并抛异常断连。
 */
public class DefaultFrameCodec implements FrameCodec {

    private final AttachmentsCodec attachmentsCodec;
    private final CompressionConfig compression;
    private final UnknownFrameTypeListener unknownFrameTypeListener;

    public DefaultFrameCodec() {
        this(new DefaultAttachmentsCodec(), CompressionConfig.none(), null);
    }

    public DefaultFrameCodec(AttachmentsCodec attachmentsCodec) {
        this(attachmentsCodec, CompressionConfig.none(), null);
    }

    public DefaultFrameCodec(CompressionConfig compression) {
        this(new DefaultAttachmentsCodec(), compression, null);
    }

    public DefaultFrameCodec(AttachmentsCodec attachmentsCodec, CompressionConfig compression) {
        this(attachmentsCodec, compression, null);
    }

    public DefaultFrameCodec(CompressionConfig compression, UnknownFrameTypeListener unknownFrameTypeListener) {
        this(new DefaultAttachmentsCodec(), compression, unknownFrameTypeListener);
    }

    public DefaultFrameCodec(AttachmentsCodec attachmentsCodec, CompressionConfig compression,
                             UnknownFrameTypeListener unknownFrameTypeListener) {
        this.attachmentsCodec = attachmentsCodec;
        this.compression = compression == null ? CompressionConfig.none() : compression;
        this.unknownFrameTypeListener = unknownFrameTypeListener;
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

        CompressType wireCompressType = frame.getCompressType();
        if (wireCompressType == CompressType.NONE && compression.shouldCompress(body.length)) {
            wireCompressType = compression.getType();
        }
        if (wireCompressType == CompressType.GZIP) {
            byte[] compressed = FrameCompression.gzip(body);
            // 压缩无收益或压缩后越界时回退明文，接收端按头部 NONE 直接读取原始字节。
            if (compressed.length < body.length && compressed.length <= ProtocolConstants.MAX_BODY_LENGTH) {
                body = compressed;
            } else {
                wireCompressType = CompressType.NONE;
            }
        } else if (wireCompressType == CompressType.SNAPPY) {
            throw new FrameProtocolException("SNAPPY compression is reserved but not implemented");
        }

        out.writeInt(ProtocolConstants.MAGIC);
        out.writeByte(frame.getVersion());
        out.writeByte(frame.getFrameType().code());
        out.writeByte(frame.getSerializeType().code());
        out.writeByte(wireCompressType.code());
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
        while (true) {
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
            byte frameTypeCode = in.readByte();
            byte serializeTypeCode = in.readByte();
            byte compressTypeCode = in.readByte();
            byte consistencyLevelCode = in.readByte();
            in.readByte(); // reserved
            int streamId = in.readInt();
            long requestId = in.readLong();
            int sequence = in.readInt();
            int bodyLength = in.readInt();
            int attachLength = in.readInt();

            ProtocolConstants.checkBodyLength(bodyLength);
            ProtocolConstants.checkAttachLength(attachLength);
            int payloadLength = bodyLength + attachLength;
            if (in.readableBytes() < payloadLength) {
                // 半包，回退读指针等待更多数据（此时 header 34B 已读，readableBytes 即剩余 body+attach）
                in.readerIndex(startReader);
                return null;
            }

            FrameType frameType = FrameType.find(frameTypeCode);
            if (frameType == null) {
                // 向前兼容：帧头自带长度，跳过整帧即可保持帧边界，连接继续服务后续请求。
                // 未知帧类型不视为协议污染——滚动升级期间新旧版本会互相发送对方未定义的帧。
                in.skipBytes(payloadLength);
                if (unknownFrameTypeListener != null) {
                    unknownFrameTypeListener.onUnknownFrameType(frameTypeCode & 0xFF, bodyLength, attachLength);
                }
                continue;
            }

            SerializeType serializeType = SerializeType.of(serializeTypeCode);
            CompressType compressType = CompressType.of(compressTypeCode);
            if (compressType == CompressType.SNAPPY) {
                throw new FrameProtocolException("unsupported RACE compressType: SNAPPY, reserved but not implemented");
            }
            ConsistencyLevel consistencyLevel = ConsistencyLevel.of(consistencyLevelCode);

            byte[] body = new byte[bodyLength];
            if (bodyLength > 0) {
                in.readBytes(body);
            }
            if (compressType == CompressType.GZIP) {
                body = FrameCompression.gunzip(body, ProtocolConstants.MAX_BODY_LENGTH);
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
}
