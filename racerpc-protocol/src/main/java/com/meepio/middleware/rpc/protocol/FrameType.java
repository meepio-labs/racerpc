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

    /**
     * 识别已知帧类型，未知返回 null。
     * <p>
     * 解码侧据此跳过新版本对端引入的帧类型（RACE 帧自带长度，跳过不会破坏帧边界），
     * 编码侧仍用 {@link #of(byte)} 保证不会写出不认识的类型。
     */
    public static FrameType find(byte code) {
        for (FrameType t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        return null;
    }
}
