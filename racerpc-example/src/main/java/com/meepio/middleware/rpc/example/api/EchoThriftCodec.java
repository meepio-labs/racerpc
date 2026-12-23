package com.meepio.middleware.rpc.example.api;

import com.meepio.demo.api.EchoProto.EchoReq;
import com.meepio.demo.api.EchoProto.EchoResp;
import com.meepio.middleware.rpc.serialize.wire.TypeRegistry;
import com.meepio.middleware.rpc.transport.thrift.ThriftMethodCodec;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.*;

/** Maps the string contract in echo.thrift to the existing EchoService messages. */
public final class EchoThriftCodec implements ThriftMethodCodec {
    public EchoThriftCodec() {
        TypeRegistry.register(EchoReq.getDescriptor().getFullName(), EchoReq.class);
        TypeRegistry.register(EchoResp.getDescriptor().getFullName(), EchoResp.class);
    }

    @Override
    public Object[] readArguments(TProtocol input) throws TException {
        String message = null;
        input.readStructBegin();
        for (TField field = input.readFieldBegin(); field.type != TType.STOP; field = input.readFieldBegin()) {
            if (field.id == 1 && field.type == TType.STRING) message = input.readString();
            else TProtocolUtil.skip(input, field.type, 64);
            input.readFieldEnd();
        }
        input.readStructEnd();
        if (message == null) throw new TProtocolException("Missing echo.message");
        return new Object[] { EchoReq.newBuilder().setMessage(message).build() };
    }

    @Override
    public void writeResult(TProtocol output, Object value) throws TException {
        output.writeStructBegin(new TStruct("echo_result"));
        output.writeFieldBegin(new TField("success", TType.STRING, (short) 0));
        output.writeString(((EchoResp) value).getMessage());
        output.writeFieldEnd();
        output.writeFieldStop();
        output.writeStructEnd();
    }
}
