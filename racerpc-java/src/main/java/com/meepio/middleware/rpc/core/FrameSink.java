package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.protocol.Frame;

import java.util.function.Consumer;

/** 流式帧写出入口。onDone 为 null 表示不需要写结果；失败原因通过回调上报。 */
interface FrameSink {

    void write(Frame frame, Consumer<Throwable> onDone);
}
