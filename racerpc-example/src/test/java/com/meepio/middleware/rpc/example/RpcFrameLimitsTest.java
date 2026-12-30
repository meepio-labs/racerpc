package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.core.*;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.stream.StreamHandler;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import com.meepio.middleware.rpc.transport.Transport;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import static org.junit.Assert.*;

public class RpcFrameLimitsTest {
    public interface Echo {
        String echo(String value);
        byte[] large();
    }

    private RpcRequest request(String method, Object... args) {
        RpcRequest req = new RpcRequest();
        req.setServiceKey("echo");
        req.setMethodName(method);
        req.setArguments(args);
        return req;
    }

    private void expectSerialize(CompletableFuture<Object> result) throws Exception {
        ExecutionException ex = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertEquals(RpcErrorCode.SERIALIZE, ((RpcException) ex.getCause()).getCode());
    }

    @Test
    public void localAndRemoteOversizeFailOnlyTheirCall() throws Exception {
        AtomicInteger connections = new AtomicInteger();
        NativeTransportFactory transport = new NativeTransportFactory() {
            @Override
            public CompletableFuture<Transport> createClientAsync(InstanceInfo instance) {
                connections.incrementAndGet();
                return super.createClientAsync(instance);
            }
        };
        SerializerFactory serializers = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        RpcServer server = new RpcServer(transport.createServer(0), serializers, mapper);
        AtomicInteger calls = new AtomicInteger();
        server.export("echo", Echo.class, new Echo() {
            public String echo(String value) { calls.incrementAndGet(); return value; }
            public byte[] large() { return new byte[ProtocolConstants.MAX_BODY_LENGTH + 1]; }
        });
        server.exportStream("echo", (arg, sender) -> {
            sender.send(new byte[ProtocolConstants.MAX_BODY_LENGTH + 1]);
            sender.close();
        });
        server.start(0);
        InstanceInfo addr = new InstanceInfo().setHost("127.0.0.1").setPort(server.getTransportServer().boundPort());
        RpcClient client = new RpcClient(transport, serializers, mapper, SerializeType.HESSIAN2);
        try {
            InvocationContext ctx = new InvocationContext();
            String large = new String(new char[ProtocolConstants.MAX_BODY_LENGTH + 1]);
            expectSerialize(client.invoke(addr, request("echo", large), ctx, 0));
            InvocationContext bigMetadata = new InvocationContext();
            bigMetadata.setTraceId(new String(new char[ProtocolConstants.MAX_ATTACH_LENGTH]));
            expectSerialize(client.invoke(addr, request("echo", "small"), bigMetadata, 0));
            assertEquals(0, calls.get());
            expectSerialize(client.invoke(addr, request("large"), ctx, 0));
            for (InvocationContext streamCtx : new InvocationContext[]{ctx, bigMetadata}) {
                CompletableFuture<Object> stream = new CompletableFuture<>();
                client.invokeStream(addr, request("stream"), streamCtx, 0, new StreamHandler() {
                    public void onData(int seq, byte[] bytes) { stream.complete("unexpected data"); }
                    public void onOpen(int id) {}
                    public void onComplete() { stream.complete("unexpected close"); }
                    public void onError(Throwable error) { stream.completeExceptionally(error); }
                });
                expectSerialize(stream);
            }
            assertEquals("ok", client.invoke(addr, request("echo", "ok"), ctx, 0).get(5, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
            assertEquals(1, connections.get());
        } finally {
            client.close();
            server.getTransportServer().shutdownGracefully();
        }
    }
}
