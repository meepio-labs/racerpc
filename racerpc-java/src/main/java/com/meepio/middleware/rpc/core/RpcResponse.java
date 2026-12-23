package com.meepio.middleware.rpc.core;

import java.io.Serializable;

/**
 * RPC 响应体（序列化进 Frame.body）。
 */
public class RpcResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    private Object value;
    private String errorCode;
    private String errorMessage;
    private boolean hasError;

    public Object getValue() { return value; }
    public void setValue(Object value) { this.value = value; }

    public String getErrorCode() { return errorCode; }
    public void setErrorCode(String errorCode) { this.errorCode = errorCode; }

    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }

    public boolean isHasError() { return hasError; }
    public void setHasError(boolean hasError) { this.hasError = hasError; }

    public static RpcResponse success(Object value) {
        RpcResponse r = new RpcResponse();
        r.setValue(value);
        return r;
    }

    public static RpcResponse error(String code, String message) {
        RpcResponse r = new RpcResponse();
        r.setHasError(true);
        r.setErrorCode(code);
        r.setErrorMessage(message);
        return r;
    }
}
