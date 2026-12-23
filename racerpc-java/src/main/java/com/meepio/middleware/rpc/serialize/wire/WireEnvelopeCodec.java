package com.meepio.middleware.rpc.serialize.wire;

import com.google.protobuf.Descriptors;
import com.google.protobuf.MessageLite;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.protocol.wire.RpcWireProto.RpcRequestWire;
import com.meepio.middleware.rpc.protocol.wire.RpcWireProto.RpcResponseWire;
import com.meepio.middleware.rpc.serialize.SerializeException;

/**
 * 跨语言控制面信封编解码：{@link RpcRequest}/{@link RpcResponse} ↔ wire proto。
 * <p>
 * 跨语言模式（frame.serializeType=PROTOBUF）下，frame.body 是
 * {@link RpcRequestWire}/{@link RpcResponseWire} 的 protobuf 字节，而非 Java POJO。
 * 业务参数本身是 protobuf 消息，每个参数 {@code toByteArray()} 后填入 wire.arguments，
 * proto 全限定名填入 wire.parameter_type_names，供对端 SDK 还原。
 * <p>
 * 设计取舍：wire 信封只承载控制面元数据 + 业务参数字节；业务参数的类型还原由
 * {@link TypeRegistry} 按 proto 全限定名驱动，与 gRPC descriptor 驱动同理。
 */
public final class WireEnvelopeCodec {

    private WireEnvelopeCodec() {
    }

    // ---------- RpcRequest ----------

    /** RpcRequest → RpcRequestWire 字节。 */
    public static byte[] encodeRequest(RpcRequest request) throws SerializeException {
        if (request == null) return new byte[0];
        try {
            RpcRequestWire.Builder b = RpcRequestWire.newBuilder();
            if (request.getServiceKey() != null) b.setServiceKey(request.getServiceKey());
            if (request.getMethodName() != null) b.setMethodName(request.getMethodName());
            Object[] args = request.getArguments();
            if (args != null) {
                for (int i = 0; i < args.length; i++) {
                    Object arg = args[i];
                    if (arg == null) {
                        b.addArguments(com.google.protobuf.ByteString.EMPTY);
                        b.addParameterTypeNames("");
                        continue;
                    }
                    if (!(arg instanceof MessageLite)) {
                        throw new SerializeException("wire request arg[" + i
                                + "] must be a protobuf message, got: "
                                + arg.getClass().getName());
                    }
                    MessageLite msg = (MessageLite) arg;
                    b.addArguments(com.google.protobuf.ByteString.copyFrom(msg.toByteArray()));
                    b.addParameterTypeNames(protoFullNameOf(msg));
                }
            }
            return b.build().toByteArray();
        } catch (SerializeException e) {
            throw e;
        } catch (Exception e) {
            throw new SerializeException("encode wire request failed", e);
        }
    }

    /** RpcRequestWire 字节 → RpcRequest（业务参数按 TypeRegistry 还原为对象）。 */
    public static RpcRequest decodeRequest(byte[] body) throws SerializeException {
        if (body == null || body.length == 0) return null;
        try {
            RpcRequestWire wire = RpcRequestWire.parseFrom(body);
            RpcRequest req = new RpcRequest();
            req.setServiceKey(wire.getServiceKey());
            req.setMethodName(wire.getMethodName());
            int n = wire.getArgumentsCount();
            Object[] args = new Object[n];
            String[] typeNames = new String[n];
            for (int i = 0; i < n; i++) {
                String fullName = wire.getParameterTypeNames(i);
                typeNames[i] = fullName;
                byte[] argBytes = wire.getArguments(i).toByteArray();
                args[i] = TypeRegistry.parse(fullName, argBytes);
            }
            req.setParameterTypeNames(typeNames);
            req.setArguments(args);
            return req;
        } catch (Exception e) {
            throw new SerializeException("decode wire request failed", e);
        }
    }

    // ---------- RpcResponse ----------

    /** RpcResponse → RpcResponseWire 字节。value 必须是 protobuf 消息或 null。 */
    public static byte[] encodeResponse(RpcResponse resp) throws SerializeException {
        if (resp == null) return new byte[0];
        try {
            RpcResponseWire.Builder b = RpcResponseWire.newBuilder();
            b.setHasError(resp.isHasError());
            if (resp.getErrorCode() != null) b.setErrorCode(resp.getErrorCode());
            if (resp.getErrorMessage() != null) b.setErrorMessage(resp.getErrorMessage());
            Object value = resp.getValue();
            if (value != null) {
                if (!(value instanceof MessageLite)) {
                    throw new SerializeException("wire response value must be a protobuf message, got: "
                            + value.getClass().getName());
                }
                MessageLite msg = (MessageLite) value;
                b.setValue(com.google.protobuf.ByteString.copyFrom(msg.toByteArray()));
                b.setValueTypeName(protoFullNameOf(msg));
            }
            return b.build().toByteArray();
        } catch (SerializeException e) {
            throw e;
        } catch (Exception e) {
            throw new SerializeException("encode wire response failed", e);
        }
    }

    /** RpcResponseWire 字节 → RpcResponse。返回值类型由 wire 内 value_type_name 自描述。 */
    public static RpcResponse decodeResponse(byte[] body) throws SerializeException {
        if (body == null || body.length == 0) return null;
        try {
            RpcResponseWire wire = RpcResponseWire.parseFrom(body);
            return rebuild(wire, null);
        } catch (Exception e) {
            throw new SerializeException("decode wire response failed", e);
        }
    }

    /** 兼容签名：显式传返回值类型名，wire 内 value_type_name 优先。 */
    public static RpcResponse decodeResponse(byte[] body, String valueProtoFullName) throws SerializeException {
        if (body == null || body.length == 0) return null;
        try {
            RpcResponseWire wire = RpcResponseWire.parseFrom(body);
            return rebuild(wire, valueProtoFullName);
        } catch (Exception e) {
            throw new SerializeException("decode wire response failed", e);
        }
    }

    private static RpcResponse rebuild(RpcResponseWire wire, String fallbackName) throws Exception {
        RpcResponse resp = new RpcResponse();
        resp.setHasError(wire.getHasError());
        resp.setErrorCode(wire.getErrorCode());
        resp.setErrorMessage(wire.getErrorMessage());
        if (!wire.getValue().isEmpty() || !wire.getValueTypeName().isEmpty()) {
            String name = (wire.getValueTypeName() != null && !wire.getValueTypeName().isEmpty())
                    ? wire.getValueTypeName() : fallbackName;
            Object value = TypeRegistry.parse(name, wire.getValue().toByteArray());
            resp.setValue(value);
        }
        return resp;
    }

    /** 取 protobuf 消息的 proto 全限定名（不含前导点）。 */
    private static String protoFullNameOf(MessageLite msg) {
        if (msg instanceof com.google.protobuf.Message) {
            Descriptors.Descriptor d = ((com.google.protobuf.Message) msg).getDescriptorForType();
            return d.getFullName();
        }
        // 极少数 MessageLite（非 Message）无 descriptor，回退到类名
        return msg.getClass().getName();
    }
}
