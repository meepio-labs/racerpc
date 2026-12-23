package com.meepio.middleware.rpc.protocol;

/**
 * 注册中心一致性级别。仅用于注册元数据语义，不涉及调用本身。
 * <ul>
 *   <li>AP：可用性优先，实例列表最终一致，适合实例发现</li>
 *   <li>CP：强一致，适合路由/限流等治理配置</li>
 * </ul>
 */
public enum ConsistencyLevel {

    AP((byte) 1),
    CP((byte) 2);

    private final byte code;

    ConsistencyLevel(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static ConsistencyLevel of(byte code) {
        for (ConsistencyLevel t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        throw new FrameProtocolException("unknown ConsistencyLevel code: " + code);
    }
}
