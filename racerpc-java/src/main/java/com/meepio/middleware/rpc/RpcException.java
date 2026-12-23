package com.meepio.middleware.rpc;

/**
 * RPC 框架统一异常。
 */
public class RpcException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final RpcErrorCode code;

    public RpcException(RpcErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    public RpcException(RpcErrorCode code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public RpcErrorCode getCode() {
        return code;
    }
}
