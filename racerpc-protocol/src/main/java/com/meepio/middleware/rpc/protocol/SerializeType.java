package com.meepio.middleware.rpc.protocol;

/**
 * 序列化算法标识。
 */
public enum SerializeType {

    PROTOBUF((byte) 1),
    HESSIAN2((byte) 2),
    JSON((byte) 3);

    private final byte code;

    SerializeType(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static SerializeType of(byte code) {
        for (SerializeType t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        throw new FrameProtocolException("unknown SerializeType code: " + code);
    }
}
