package com.meepio.middleware.rpc.protocol;

/**
 * 出站正文压缩策略。
 * <p>
 * 压缩只作用于 frame body，attachments 始终保持明文，接收方无需解压即可读取 traceId 等路由信息。
 * 是否压缩由 body 长度阈值决定，过小的正文压缩后反而变大，保持 NONE。
 * 阈值为 0 时所有非空 body 都可参与压缩，阈值为负时回落到默认 1024。
 */
public final class CompressionConfig {

    public static final int DEFAULT_MIN_BYTES = 1024;

    private static final CompressionConfig NONE = new CompressionConfig(CompressType.NONE, 0);

    private final CompressType type;
    private final int minBytes;

    private CompressionConfig(CompressType type, int minBytes) {
        this.type = type;
        this.minBytes = minBytes;
    }

    public static CompressionConfig none() {
        return NONE;
    }

    public static CompressionConfig gzip() {
        return gzip(DEFAULT_MIN_BYTES);
    }

    public static CompressionConfig gzip(int minBytes) {
        if (minBytes < 0) {
            minBytes = DEFAULT_MIN_BYTES;
        }
        return new CompressionConfig(CompressType.GZIP, minBytes);
    }

    /**
     * 解析配置值。仅接受 none / gzip，SNAPPY 在协议中保留但尚未实现。
     */
    public static CompressionConfig of(String type, int minBytes) {
        if (type == null || type.isEmpty() || "none".equalsIgnoreCase(type)) {
            return NONE;
        }
        if ("gzip".equalsIgnoreCase(type)) {
            return gzip(minBytes);
        }
        throw new IllegalArgumentException("unsupported rpc compress type: " + type + " (supported: none, gzip)");
    }

    public CompressType getType() {
        return type;
    }

    public int getMinBytes() {
        return minBytes;
    }

    public boolean isEnabled() {
        return type != CompressType.NONE;
    }

    public boolean shouldCompress(int bodyLength) {
        return isEnabled() && bodyLength > 0 && bodyLength >= minBytes;
    }
}
