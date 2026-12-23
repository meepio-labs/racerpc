package com.meepio.middleware.rpc.protocol;

/** 帧的内容不符合 RACE 协议。 */
public class FrameProtocolException extends IllegalArgumentException {
    public FrameProtocolException(String message) {
        super(message);
    }
}
