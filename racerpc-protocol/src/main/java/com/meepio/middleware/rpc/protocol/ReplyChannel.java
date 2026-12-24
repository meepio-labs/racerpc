package com.meepio.middleware.rpc.protocol;

import java.util.function.Consumer;

/**
 * 服务端回写通道的可选能力视图。传输实现可以用它暴露出站缓冲的可写状态与写完成结果，
 * 供流式发送做背压；不实现该接口的传输继续保持 fire-and-forget 语义。
 */
public interface ReplyChannel {

    /** 连接仍然可用且出站缓冲低于高水位时返回 true。 */
    boolean isWritable();

    /** 连接是否仍然可用（未关闭）。 */
    default boolean isActive() {
        return true;
    }

    /**
     * 等待出站缓冲降到高水位以下。返回 false 表示等待超时。
     * 调用方应自行限定单次等待时长并检查取消状态。
     */
    boolean awaitWritable(long timeoutMillis) throws InterruptedException;

    /**
     * 写一帧。写成功时 onDone 收到 null，失败时收到失败原因；onDone 可以为 null。
     * 同步失败允许直接抛出异常。
     */
    void write(Frame frame, Consumer<Throwable> onDone);

    /** 兼容既有 Consumer 风格的写入口。 */
    default void accept(Frame frame) {
        write(frame, null);
    }
}
