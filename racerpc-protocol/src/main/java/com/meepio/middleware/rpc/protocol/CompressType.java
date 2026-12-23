package com.meepio.middleware.rpc.protocol;

/**
 * 压缩算法标识。
 */
public enum CompressType {

    NONE((byte) 0),
    GZIP((byte) 1),
    SNAPPY((byte) 2);

    private final byte code;

    CompressType(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static CompressType of(byte code) {
        for (CompressType t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        throw new FrameProtocolException("unknown CompressType code: " + code);
    }
}
