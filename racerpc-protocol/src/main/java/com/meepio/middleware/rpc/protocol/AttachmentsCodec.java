package com.meepio.middleware.rpc.protocol;

/**
 * attachments 编解码 SPI。
 */
public interface AttachmentsCodec {

    /** 返回编码后的字节。空附件返回空数组。 */
    byte[] encode(java.util.Map<String, String> attachments);

    java.util.Map<String, String> decode(byte[] bytes);
}
