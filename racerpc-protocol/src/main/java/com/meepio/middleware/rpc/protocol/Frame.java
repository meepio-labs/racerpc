package com.meepio.middleware.rpc.protocol;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 协议帧数据模型。34B 定长头 + body + attachments。
 * 字段含义见 TRD 第 3 章。
 */
public class Frame {

    private byte version = ProtocolConstants.VERSION;
    private FrameType frameType;
    private SerializeType serializeType = SerializeType.PROTOBUF;
    private CompressType compressType = CompressType.NONE;
    private ConsistencyLevel consistencyLevel = ConsistencyLevel.AP;
    private int streamId;
    private long requestId;
    private int sequence;
    private byte[] body;
    private Map<String, String> attachments;

    // Local identity supplied by the listener. Never serialized or derived from caller metadata.
    private transient Object inboundConnection;
    public Object getInboundConnection() { return inboundConnection; }
    public Frame setInboundConnection(Object connection) {
        this.inboundConnection = connection;
        return this;
    }

    private transient String inboundProtocol = "unknown";

    public String getInboundProtocol() { return inboundProtocol; }
    public Frame setInboundProtocol(String protocol) {
        this.inboundProtocol = protocol;
        return this;
    }

    // Transport-local return path. The wire codecs only encode protocol fields.
    private transient java.util.function.Consumer<Frame> replyWriter;

    public Frame setReplyWriter(java.util.function.Consumer<Frame> writer) {
        this.replyWriter = writer;
        return this;
    }

    public java.util.function.Consumer<Frame> getReplyWriter() {
        return replyWriter;
    }

    // Optional writability/write-result view of the same return path.
    private transient ReplyChannel replyChannel;

    public Frame setReplyChannel(ReplyChannel channel) {
        this.replyChannel = channel;
        return this;
    }

    public ReplyChannel getReplyChannel() {
        return replyChannel;
    }

    public Frame response(FrameType type) {
        return new Frame().setFrameType(type).setRequestId(requestId).setStreamId(streamId)
                .setSerializeType(serializeType).setConsistencyLevel(consistencyLevel)
                .setReplyWriter(replyWriter).setReplyChannel(replyChannel);
    }

    public byte getVersion() {
        return version;
    }

    public Frame setVersion(byte version) {
        this.version = version;
        return this;
    }

    public FrameType getFrameType() {
        return frameType;
    }

    public Frame setFrameType(FrameType frameType) {
        this.frameType = frameType;
        return this;
    }

    public SerializeType getSerializeType() {
        return serializeType;
    }

    public Frame setSerializeType(SerializeType serializeType) {
        this.serializeType = serializeType;
        return this;
    }

    public CompressType getCompressType() {
        return compressType;
    }

    public Frame setCompressType(CompressType compressType) {
        this.compressType = compressType;
        return this;
    }

    public ConsistencyLevel getConsistencyLevel() {
        return consistencyLevel;
    }

    public Frame setConsistencyLevel(ConsistencyLevel consistencyLevel) {
        this.consistencyLevel = consistencyLevel;
        return this;
    }

    public int getStreamId() {
        return streamId;
    }

    public Frame setStreamId(int streamId) {
        this.streamId = streamId;
        return this;
    }

    public long getRequestId() {
        return requestId;
    }

    public Frame setRequestId(long requestId) {
        this.requestId = requestId;
        return this;
    }

    public int getSequence() {
        return sequence;
    }

    public Frame setSequence(int sequence) {
        this.sequence = sequence;
        return this;
    }

    public byte[] getBody() {
        return body;
    }

    public Frame setBody(byte[] body) {
        this.body = body;
        return this;
    }

    public Map<String, String> getAttachments() {
        if (attachments == null) {
            return Collections.emptyMap();
        }
        return attachments;
    }

    public Frame setAttachments(Map<String, String> attachments) {
        this.attachments = attachments;
        return this;
    }

    public Frame addAttachment(String key, String value) {
        if (this.attachments == null) {
            this.attachments = new HashMap<String, String>();
        }
        this.attachments.put(key, value);
        return this;
    }

    public String getAttachment(String key) {
        if (attachments == null) {
            return null;
        }
        return attachments.get(key);
    }

    @Override
    public String toString() {
        return "Frame{" + frameType + ", reqId=" + requestId + ", streamId=" + streamId
                + ", seq=" + sequence + ", bodyLen=" + (body == null ? 0 : body.length)
                + ", attach=" + getAttachments().size() + "}";
    }
}
