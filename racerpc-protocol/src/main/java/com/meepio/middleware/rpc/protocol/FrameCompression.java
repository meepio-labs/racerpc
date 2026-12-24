package com.meepio.middleware.rpc.protocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * 帧正文 gzip 编解码。
 * <p>
 * 解压端必须限制输出大小：bodyLength 只约束压缩后的字节数，压缩比可以做到极高，
 * 不设上限就会让一个合法长度的帧在解压时耗尽内存。
 */
public final class FrameCompression {

    private static final int BUFFER_SIZE = 8192;

    private FrameCompression() {
    }

    public static byte[] gzip(byte[] body) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(body.length / 2, 64));
            try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
                gzip.write(body);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new FrameProtocolException("gzip compress failed: " + e.getMessage());
        }
    }

    public static byte[] gunzip(byte[] body, int maxBytes) {
        if (body.length == 0) {
            throw new FrameProtocolException("empty body marked as GZIP");
        }
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(body.length * 4, maxBytes));
            byte[] buffer = new byte[BUFFER_SIZE];
            int total = 0;
            try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(body))) {
                int read;
                while ((read = gzip.read(buffer)) != -1) {
                    total += read;
                    if (total > maxBytes) {
                        throw new FrameProtocolException(
                                "decompressed body exceeds limit " + maxBytes + " bytes");
                    }
                    out.write(buffer, 0, read);
                }
            }
            return out.toByteArray();
        } catch (FrameProtocolException e) {
            throw e;
        } catch (IOException e) {
            throw new FrameProtocolException("gzip decompress failed: " + e.getMessage());
        }
    }
}
