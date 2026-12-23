package com.meepio.middleware.rpc.protocol;

/**
 * CONTROL 帧的子动作。
 */
public enum ControlAction {

    /** 优雅下线摘流量 */
    SHUTDOWN_NOTICE((byte) 1),
    /** 预热放量 */
    PREHEAT((byte) 2);

    private final byte code;

    ControlAction(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static ControlAction of(byte code) {
        for (ControlAction t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        throw new IllegalArgumentException("unknown ControlAction code: " + code);
    }
}
