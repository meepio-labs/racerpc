package com.meepio.middleware.rpc.protocol;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * attachments 紧凑 kv 编解码。
 * 格式：[entryCount(2B)] [keyLen(2B) key][valLen(4B) val] ...
 */
public class DefaultAttachmentsCodec implements AttachmentsCodec {

    @Override
    public byte[] encode(Map<String, String> attachments) {
        if (attachments == null || attachments.isEmpty()) {
            return new byte[0];
        }
        // Each entry needs at least a key length and a value length.
        if (attachments.size() > (ProtocolConstants.MAX_ATTACH_LENGTH - Short.BYTES) / (Short.BYTES + Integer.BYTES)) {
            throw new FrameProtocolException("too many attachment entries");
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeShort(out, attachments.size());
        for (Map.Entry<String, String> e : attachments.entrySet()) {
            if (e.getKey() == null) {
                throw new FrameProtocolException("null attachment key");
            }
            int remaining = ProtocolConstants.MAX_ATTACH_LENGTH - out.size() - Short.BYTES - Integer.BYTES;
            byte[] k = encodeString(e.getKey(), remaining);
            byte[] v = encodeString(e.getValue() == null ? "" : e.getValue(), remaining - k.length);
            writeShort(out, k.length);
            out.write(k, 0, k.length);
            writeInt(out, v.length);
            out.write(v, 0, v.length);
        }
        return out.toByteArray();
    }

    private static byte[] encodeString(String value, int remaining) {
        // UTF-8 for a Java String needs at least one byte per UTF-16 code unit.
        if (value.length() > remaining) {
            throw new FrameProtocolException("attachments exceed " + ProtocolConstants.MAX_ATTACH_LENGTH + " bytes");
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > remaining) {
            throw new FrameProtocolException("attachments exceed " + ProtocolConstants.MAX_ATTACH_LENGTH + " bytes");
        }
        return bytes;
    }

    @Override
    public Map<String, String> decode(byte[] bytes) {
        Map<String, String> result = new HashMap<String, String>();
        if (bytes == null || bytes.length == 0) {
            return result;
        }
        ProtocolConstants.checkAttachLength(bytes.length);
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        requireRemaining(buf, Short.BYTES);
        int count = buf.getShort() & 0xFFFF;
        for (int i = 0; i < count; i++) {
            requireRemaining(buf, Short.BYTES);
            String key = readString(buf, buf.getShort() & 0xFFFF);
            requireRemaining(buf, Integer.BYTES);
            String value = readString(buf, buf.getInt());
            result.put(key, value);
        }
        if (buf.hasRemaining()) {
            throw new FrameProtocolException("trailing attachment bytes");
        }
        return result;
    }

    private static void requireRemaining(ByteBuffer buf, int length) {
        if (length < 0 || length > buf.remaining()) {
            throw new FrameProtocolException("invalid attachment field length: " + length);
        }
    }

    private static String readString(ByteBuffer buf, int length) {
        requireRemaining(buf, length);
        String value = new String(buf.array(), buf.position(), length, StandardCharsets.UTF_8);
        buf.position(buf.position() + length);
        return value;
    }

    private void writeShort(ByteArrayOutputStream out, int v) {
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }

    private void writeInt(ByteArrayOutputStream out, int v) {
        out.write((v >>> 24) & 0xFF);
        out.write((v >>> 16) & 0xFF);
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }
}
