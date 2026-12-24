package com.meepio.middleware.rpc.protocol;

/**
 * 协议帧常量。自研协议 magic = 0x52414345 (ASCII "RACE")。
 */
public final class ProtocolConstants {

    /** 魔数，4 字节，抓包识别用 */
    public static final int MAGIC = 0x52414345;

    /** 协议版本 */
    public static final byte VERSION = 1;

    /** 定长头长度（字节）：magic(4)+version(1)+frameType(1)+serializeType(1)+compressType(1)+consistencyLevel(1)+reserved(1)+streamId(4)+requestId(8)+sequence(4)+bodyLength(4)+attachLength(4) = 34 */
    public static final int HEADER_LENGTH = 34;

    /** 单帧序列化正文和编码后附件的字节上限，均包含边界值。 */
    public static final int MAX_BODY_LENGTH = 10 * 1024 * 1024;
    public static final int MAX_ATTACH_LENGTH = 64 * 1024;

    public static void checkBodyLength(int length) {
        if (length < 0 || length > MAX_BODY_LENGTH) {
            throw new FrameProtocolException("invalid bodyLength " + length + " (max " + MAX_BODY_LENGTH + ")");
        }
    }

    static void checkAttachLength(int length) {
        if (length < 0 || length > MAX_ATTACH_LENGTH) {
            throw new FrameProtocolException("invalid attachLength " + length + " (max " + MAX_ATTACH_LENGTH + ")");
        }
    }

    /** attachments 中常用 key */
    public static final String ATTACH_TRACE_ID = "traceId";
    public static final String ATTACH_SPAN_ID = "spanId";
    public static final String ATTACH_GRAY_TAG = "grayTag";
    public static final String ATTACH_TENANT_ID = "tenantId";
    public static final String ATTACH_AUTH_TOKEN = "authToken";
    public static final String ATTACH_CALLER = "caller";
    public static final String ATTACH_SERVICE_KEY = "serviceKey";
    public static final String ATTACH_METHOD_NAME = "methodName";

    private ProtocolConstants() {
    }
}
