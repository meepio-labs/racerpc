package com.meepio.middleware.rpc;

/**
 * RPC 错误码。
 */
public enum RpcErrorCode {

    TIMEOUT,
    NO_PROVIDER,
    SERIALIZE,
    NETWORK,
    LIMIT,
    CIRCUIT,
    BAD_REQUEST,
    UNAUTHORIZED,
    FORBIDDEN,
    UNKNOWN;

    public static RpcErrorCode fromWire(String name) {
        for (RpcErrorCode code : values()) {
            if (code.name().equals(name)) return code;
        }
        return UNKNOWN;
    }
}
