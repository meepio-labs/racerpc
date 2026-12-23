package com.meepio.middleware.rpc.serialize;

import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import org.junit.After;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * ProtobufSerializer 单测：覆盖三条路由——
 * 1) protobuf 消息走 wire format（跨语言字节等价）；
 * 2) 控制面信封 RpcResponse 走 WireEnvelopeCodec（错误响应，无 value）；
 * 3) 非 protobuf POJO（非信封）走 JSON 回退。
 */
public class ProtobufSerializerTest {

    private final ProtobufSerializer serializer = new ProtobufSerializer();

    @After
    public void tearDown() {
        TypeRegistry.clear();
    }

    @Test
    public void typeIsProtobuf() {
        assertEquals(SerializeType.PROTOBUF, serializer.type());
    }

    @Test
    public void protobufMessageRoundTrip() throws Exception {
        FileDescriptorSet original = FileDescriptorSet.newBuilder()
                .addFile(DescriptorProtos.FileDescriptorProto.newBuilder()
                        .setName("hello.proto")
                        .setSyntax("proto3")
                        .build())
                .build();
        byte[] bytes = serializer.serialize(original);
        assertArrayEquals(original.toByteArray(), bytes);

        FileDescriptorSet back = serializer.deserialize(bytes, FileDescriptorSet.class);
        assertEquals(original, back);
        assertEquals("hello.proto", back.getFile(0).getName());
    }

    @Test
    public void envelopeResponseErrorRoundTrip() {
        // RpcResponse 现在走 wire 信封（错误响应，无 value，不需要 TypeRegistry）
        RpcResponse resp = RpcResponse.error("BAD", "boom");
        byte[] bytes = serializer.serialize(resp);
        RpcResponse back = serializer.deserialize(bytes, RpcResponse.class);
        assertTrue(back.isHasError());
        assertEquals("BAD", back.getErrorCode());
        assertEquals("boom", back.getErrorMessage());
        assertFalse(bytes.length == 0);
    }

    @Test
    public void envelopeResponseWithProtoValueRoundTrip() {
        TypeRegistry.register("google.protobuf.FileDescriptorSet", FileDescriptorSet.class);
        FileDescriptorSet val = FileDescriptorSet.newBuilder()
                .addFile(DescriptorProtos.FileDescriptorProto.newBuilder().setName("v.proto").build())
                .build();
        RpcResponse resp = RpcResponse.success(val);
        byte[] bytes = serializer.serialize(resp);
        RpcResponse back = serializer.deserialize(bytes, RpcResponse.class);
        assertEquals(val, back.getValue());
    }

    /** 非信封、非 protobuf 的 POJO 仍走 JSON 回退。 */
    @Test
    public void plainPojoFallsBackToJson() {
        byte[] bytes = serializer.serialize("ok-string");
        assertTrue(new String(bytes).contains("ok-string"));
    }

    @Test
    public void nullAndEmpty() {
        assertEquals(0, serializer.serialize(null).length);
        assertEquals(null, serializer.deserialize(null, FileDescriptorSet.class));
        assertEquals(null, serializer.deserialize(new byte[0], FileDescriptorSet.class));
    }
}
