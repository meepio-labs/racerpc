package com.meepio.middleware.rpc.transport.grpc;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.transport.TransportServer;

/**
 * gRPC 传输栈工厂。type = "grpc"。
 */
public class GrpcTransportFactory implements TransportFactory {

    @Override
    public Transport createClient(InstanceInfo instance) {
        return new GrpcTransport(instance);
    }

    @Override
    public TransportServer createServer(int port) {
        return new GrpcTransportServer();
    }

    @Override
    public String type() {
        return "grpc";
    }
}
