package com.meepio.middleware.rpc.transport.nativec;

import com.meepio.middleware.rpc.protocol.Frame;
import java.util.function.Consumer;

/** 回写到接收请求的连接。 */
public class NativeResponseWriter implements Consumer<Frame> {
    @Override
    public void accept(Frame response) {
        Consumer<Frame> writer = response.getReplyWriter();
        if (writer == null) {
            throw new IllegalStateException("missing request reply channel");
        }
        writer.accept(response);
    }
}
