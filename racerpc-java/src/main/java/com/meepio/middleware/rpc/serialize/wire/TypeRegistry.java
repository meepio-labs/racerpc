package com.meepio.middleware.rpc.serialize.wire;

import com.google.protobuf.MessageLite;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 跨语言 wire 信封的类型注册表。
 * <p>
 * wire 信封里业务参数以 {@code bytes} 传输，{@code parameter_type_names} 记录每个参数的
 * proto 全限定名（如 {@code com.meepio.demo.api.HelloReq}）。本注册表把全限定名映射到
 * Java 生成的 protobuf 消息 Class，供反序列化时按 {@code parseFrom(byte[])} 还原。
 * <p>
 * 注册由 codegen 生成的 ProviderBase/Stub 在 static 初始化或 export 时调用
 * {@link #register(String, Class)} 完成。未注册的类型在反序列化时抛
 * {@link IllegalArgumentException}——这是跨语言互通的显式契约，不容忍静默失败。
 */
public final class TypeRegistry {

    private static final Map<String, Class<?>> REGISTRY = new ConcurrentHashMap<String, Class<?>>();

    private TypeRegistry() {
    }

    /** 注册 proto 全限定名 → Java protobuf 消息 Class。 */
    public static void register(String protoFullName, Class<?> clazz) {
        if (protoFullName == null || protoFullName.isEmpty() || clazz == null) return;
        REGISTRY.put(protoFullName, clazz);
    }

    /** 查找。找不到返回 null（由调用方决定是否报错）。 */
    public static Class<?> find(String protoFullName) {
        if (protoFullName == null) return null;
        return REGISTRY.get(protoFullName);
    }

    /**
     * 用注册的类型把 bytes 还原成 protobuf 消息对象。
     *
     * @param protoFullName 参数的 proto 全限定名
     * @param bytes         参数序列化字节
     * @return 还原后的 protobuf 消息；空字节可表示有类型的默认消息
     * @throws Exception 类型未注册或 parseFrom 失败
     */
    public static Object parse(String protoFullName, byte[] bytes) throws Exception {
        if (bytes == null || (bytes.length == 0 && (protoFullName == null || protoFullName.isEmpty()))) return null;
        Class<?> clazz = find(protoFullName);
        if (clazz == null) {
            throw new IllegalArgumentException(
                    "wire type not registered: " + protoFullName
                            + " (call TypeRegistry.register at provider/consumer init)");
        }
        if (!MessageLite.class.isAssignableFrom(clazz)) {
            throw new IllegalArgumentException(
                    "wire type not a protobuf message: " + protoFullName + " -> " + clazz);
        }
        Method parseFrom = clazz.getMethod("parseFrom", byte[].class);
        return parseFrom.invoke(null, bytes);
    }

    /** 仅供测试清理。 */
    public static void clear() {
        REGISTRY.clear();
    }
}
