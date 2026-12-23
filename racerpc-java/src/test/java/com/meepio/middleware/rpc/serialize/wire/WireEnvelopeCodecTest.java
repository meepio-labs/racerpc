package com.meepio.middleware.rpc.serialize.wire;

import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.protocol.wire.RpcWireProto.RpcRequestWire;
import com.meepio.middleware.rpc.serialize.SerializeException;
import org.junit.After;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * WireEnvelopeCodec round-trip 单测。
 * <p>
 * 用 {@link RpcRequestWire}（本身是 protobuf 消息）充当业务参数/返回值，验证：
 * 1) RpcRequest → wire bytes → RpcRequest 还原（参数类型 + 字节一致）；
 * 2) RpcResponse（成功/错误）→ wire bytes → RpcResponse 还原；
 * 3) TypeRegistry 未注册时反序列化显式报错（跨语言契约不容忍静默失败）。
 */
public class WireEnvelopeCodecTest {

    private static final String PROTO_NAME = "rpc.RpcRequestWire";

    @After
    public void tearDown() {
        TypeRegistry.clear();
    }

    @Test
    public void requestRoundTrip() {
        TypeRegistry.register(PROTO_NAME, RpcRequestWire.class);

        // 业务参数：一个 protobuf 消息
        RpcRequestWire arg = RpcRequestWire.newBuilder()
                .setServiceKey("demo.HelloService")
                .setMethodName("SayHello")
                .addArguments(com.google.protobuf.ByteString.copyFromUtf8("payload-bytes"))
                .addParameterTypeNames("demo.HelloReq")
                .build();

        RpcRequest original = new RpcRequest();
        original.setServiceKey("default/demo.HelloService:1.0.0");
        original.setMethodName("sayHello");
        original.setParameterTypeNames(new String[]{PROTO_NAME});
        original.setArguments(new Object[]{arg});

        byte[] bytes = WireEnvelopeCodec.encodeRequest(original);

        RpcRequest back = WireEnvelopeCodec.decodeRequest(bytes);
        assertEquals("default/demo.HelloService:1.0.0", back.getServiceKey());
        assertEquals("sayHello", back.getMethodName());
        assertEquals(1, back.getArguments().length);
        // 参数被 TypeRegistry 还原成 protobuf 消息
        assertTrue("arg should be RpcRequestWire", back.getArguments()[0] instanceof RpcRequestWire);
        RpcRequestWire backArg = (RpcRequestWire) back.getArguments()[0];
        assertEquals(arg, backArg);
        // 字节等价（跨语言互通前提：对端 Go 拿到同样字节 parseFrom 出等价对象）
        assertArrayEquals(arg.toByteArray(), backArg.toByteArray());
    }

    @Test
    public void responseSuccessRoundTrip() {
        TypeRegistry.register(PROTO_NAME, RpcRequestWire.class);

        RpcRequestWire value = RpcRequestWire.newBuilder()
                .setServiceKey("resp-value")
                .build();
        RpcResponse original = RpcResponse.success(value);

        byte[] bytes = WireEnvelopeCodec.encodeResponse(original);
        RpcResponse back = WireEnvelopeCodec.decodeResponse(bytes);

        assertFalse(back.isHasError());
        assertTrue(back.getValue() instanceof RpcRequestWire);
        assertEquals(value, back.getValue());
    }

    @Test
    public void responseErrorRoundTrip() {
        RpcResponse original = RpcResponse.error("BAD_REQUEST", "method not found");
        byte[] bytes = WireEnvelopeCodec.encodeResponse(original);
        RpcResponse back = WireEnvelopeCodec.decodeResponse(bytes);

        assertTrue(back.isHasError());
        assertEquals("BAD_REQUEST", back.getErrorCode());
        assertEquals("method not found", back.getErrorMessage());
        assertNull(back.getValue());
    }

    @Test(expected = SerializeException.class)
    public void unregisteredTypeFailsExplicitly() {
        // 不注册类型，反序列化应抛错而非静默返回 null
        RpcRequestWire arg = RpcRequestWire.newBuilder().setServiceKey("x").build();
        RpcRequest req = new RpcRequest();
        req.setServiceKey("svc");
        req.setMethodName("m");
        req.setArguments(new Object[]{arg});
        byte[] bytes = WireEnvelopeCodec.encodeRequest(req);
        WireEnvelopeCodec.decodeRequest(bytes); // 期望抛 SerializeException
    }
}
