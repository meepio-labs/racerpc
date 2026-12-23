package com.meepio.middleware.rpc.protocol;

/**
 * 协议帧类型。
 */
public enum FrameType {

    REQUEST((byte) 1),
    RESPONSE((byte) 2),
    STREAM_OPEN((byte) 3),
    STREAM_DATA((byte) 4),
    STREAM_CLOSE((byte) 5),
    STREAM_RST((byte) 6),
    HEARTBEAT_PING((byte) 7),
    HEARTBEAT_PONG((byte) 8),
    CONTROL((byte) 9);

    private final byte code;

    FrameType(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static FrameType of(byte code) {
        for (FrameType t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        throw new FrameProtocolException("unknown FrameType code: " + code);
    }
}
