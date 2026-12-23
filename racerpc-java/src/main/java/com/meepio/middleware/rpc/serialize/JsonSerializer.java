package com.meepio.middleware.rpc.serialize;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.meepio.middleware.rpc.protocol.SerializeType;

/**
 * JSON 序列化（基于 Gson），调试友好。
 */
public class JsonSerializer implements Serializer {

    private final Gson gson = new GsonBuilder().disableHtmlEscaping().create();

    @Override
    public byte[] serialize(Object obj) throws SerializeException {
        if (obj == null) {
            return new byte[0];
        }
        try {
            return gson.toJson(obj).getBytes("UTF-8");
        } catch (Exception e) {
            throw new SerializeException("json serialize failed", e);
        }
    }

    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) throws SerializeException {
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        try {
            return gson.fromJson(new String(bytes, "UTF-8"), clazz);
        } catch (Exception e) {
            throw new SerializeException("json deserialize failed", e);
        }
    }

    @Override
    public SerializeType type() {
        return SerializeType.JSON;
    }
}
