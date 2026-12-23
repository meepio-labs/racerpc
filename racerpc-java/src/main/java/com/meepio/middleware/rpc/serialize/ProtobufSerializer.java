package com.meepio.middleware.rpc.serialize;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.protobuf.MessageLite;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.wire.WireEnvelopeCodec;

import java.lang.reflect.Method;

/**
 * Protobuf 序列化，跨语言互通的基础。
 * <p>
 * 三条路由：
 * <ul>
 *   <li>对象是 {@link MessageLite} 子类 → protobuf wire format（{@code toByteArray} /
 *       {@code parseFrom(byte[])}），字节流与 Go/Python/Node 的 protobuf SDK 完全等价。</li>
 *   <li>对象是控制面信封 {@link RpcRequest}/{@link RpcResponse} → 委托
 *       {@link WireEnvelopeCodec}：信封本身用 {@code RpcRequestWire}/{@code RpcResponseWire}
 *       protobuf 编码，业务参数/返回值作为内嵌字节携带（类型由 {@code TypeRegistry} 还原）。
 *       这是跨语言互通的控制面契约。</li>
 *   <li>其他 POJO → 回退 JSON（Gson），保证与既有 Java-only 调用链兼容。</li>
 * </ul>
 */
public class ProtobufSerializer implements Serializer {

    private static final Class<?> MESSAGE_LITE_CLASS = loadMessageLite();

    private final Gson gson = new GsonBuilder().disableHtmlEscaping().create();

    @Override
    public byte[] serialize(Object obj) throws SerializeException {
        if (obj == null) {
            return new byte[0];
        }
        if (obj instanceof RpcRequest) {
            return WireEnvelopeCodec.encodeRequest((RpcRequest) obj);
        }
        if (obj instanceof RpcResponse) {
            return WireEnvelopeCodec.encodeResponse((RpcResponse) obj);
        }
        if (isProtobufMessage(obj.getClass())) {
            try {
                return ((MessageLite) obj).toByteArray();
            } catch (Exception e) {
                throw new SerializeException("protobuf serialize failed", e);
            }
        }
        try {
            return gson.toJson(obj).getBytes("UTF-8");
        } catch (Exception e) {
            throw new SerializeException("protobuf(fallback json) serialize failed", e);
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) throws SerializeException {
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        if (clazz == RpcRequest.class) {
            return (T) WireEnvelopeCodec.decodeRequest(bytes);
        }
        if (clazz == RpcResponse.class) {
            return (T) WireEnvelopeCodec.decodeResponse(bytes);
        }
        if (isProtobufMessage(clazz)) {
            try {
                Method parseFrom = clazz.getMethod("parseFrom", byte[].class);
                return (T) parseFrom.invoke(null, bytes);
            } catch (NoSuchMethodException e) {
                throw new SerializeException(
                        "protobuf deserialize failed: no parseFrom(byte[]) on " + clazz.getName(), e);
            } catch (Exception e) {
                throw new SerializeException("protobuf deserialize failed", e);
            }
        }
        try {
            return gson.fromJson(new String(bytes, "UTF-8"), clazz);
        } catch (Exception e) {
            throw new SerializeException("protobuf(fallback json) deserialize failed", e);
        }
    }

    @Override
    public SerializeType type() {
        return SerializeType.PROTOBUF;
    }

    private static boolean isProtobufMessage(Class<?> clazz) {
        if (MESSAGE_LITE_CLASS == null) {
            return false;
        }
        return MESSAGE_LITE_CLASS.isAssignableFrom(clazz);
    }

    private static Class<?> loadMessageLite() {
        try {
            return Class.forName("com.google.protobuf.MessageLite");
        } catch (ClassNotFoundException e) {
            return null;
        }
    }
}
