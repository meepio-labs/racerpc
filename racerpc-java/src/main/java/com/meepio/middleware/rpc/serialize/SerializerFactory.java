package com.meepio.middleware.rpc.serialize;

import com.meepio.middleware.rpc.protocol.SerializeType;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 序列化工厂，按 SerializeType 路由。默认注册 Hessian2/JSON/Protobuf。
 * <p>
 * 跨语言互通场景应使用 {@link SerializeType#PROTOBUF}（见 {@link ProtobufSerializer}）。
 */
public class SerializerFactory {

    private final Map<SerializeType, Serializer> serializers = new ConcurrentHashMap<SerializeType, Serializer>();
    private SerializeType defaultType = SerializeType.HESSIAN2;

    public SerializerFactory() {
        register(new Hessian2Serializer());
        register(new JsonSerializer());
        register(new ProtobufSerializer());
    }

    public void register(Serializer serializer) {
        serializers.put(serializer.type(), serializer);
    }

    public Serializer get(SerializeType type) {
        Serializer s = serializers.get(type);
        if (s == null) {
            throw new IllegalArgumentException("no serializer for type: " + type);
        }
        return s;
    }

    /** 设置默认序列化器（跨语言场景设为 PROTOBUF）。 */
    public void setDefaultType(SerializeType type) {
        if (type == null || !serializers.containsKey(type)) {
            throw new IllegalArgumentException("unsupported default serialize type: " + type);
        }
        this.defaultType = type;
    }

    public SerializeType getDefaultType() {
        return defaultType;
    }

    /** 默认序列化器（默认 Hessian2，Java 内部高兼容；跨语言可切 PROTOBUF）。 */
    public Serializer defaultSerializer() {
        return serializers.get(defaultType);
    }
}
