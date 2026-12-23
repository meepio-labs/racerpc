package com.meepio.middleware.rpc.example.api;

import com.meepio.demo.api.EchoProto;
import com.meepio.middleware.rpc.transport.grpc.GrpcContract;
import com.meepio.middleware.rpc.transport.thrift.ThriftMethod;
import com.meepio.middleware.rpc.protocol.SerializeType;

/**
 * 跨语言 conformance 用的 Echo 服务接口。
 * 参数/返回值均为 protobuf 消息（EchoProto.EchoReq / EchoProto.EchoResp），
 * 经 wire 信封跨语言互通。method 名 "echo" 与 Go 侧 serviceKey/方法名对齐。
 */
@GrpcContract(schema = EchoProto.class)
public interface EchoService {
    @ThriftMethod(value = EchoThriftCodec.class, envelope = SerializeType.PROTOBUF)
    EchoProto.EchoResp echo(EchoProto.EchoReq request);
}
