package com.meepio.middleware.rpc.serialize;

import com.meepio.middleware.rpc.protocol.SerializeType;

/**
 * 序列化 SPI。
 */
public interface Serializer {

    byte[] serialize(Object obj) throws SerializeException;

    <T> T deserialize(byte[] bytes, Class<T> clazz) throws SerializeException;

    SerializeType type();
}
