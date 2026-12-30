package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.transport.TransportServer;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * RpcServer.lookup 精确重载匹配测试。
 */
public class RpcServerLookupTest {

    private static final String SERVICE = "test/Overload:1";
    private static final SerializerFactory SERIALIZERS = new SerializerFactory();

    public interface Overloaded {
        String echo(String value);
        String echo(Integer value);
        String unique(String value);
    }

    @Test
    public void resolvesOverloadByParameterTypes() throws Exception {
        RpcServer server = newServer();
        RpcResponse string = rawCall(server, "echo", new String[]{"java.lang.String"}, new Object[]{"hi"});
        assertFalse(string.isHasError());
        assertEquals("string:hi", string.getValue());
        RpcResponse integer = rawCall(server, "echo", new String[]{"java.lang.Integer"}, new Object[]{5});
        assertFalse("err=" + integer.getErrorCode() + " msg=" + integer.getErrorMessage(), integer.isHasError());
        assertEquals("integer:5", integer.getValue());
    }

    @Test
    public void ambiguousOverloadWithoutTypesIsBadRequest() throws Exception {
        RpcServer server = newServer();
        RpcResponse response = rawCall(server, "echo", null, new Object[]{"hi"});
        assertTrue(response.isHasError());
        assertEquals("BAD_REQUEST", response.getErrorCode());
    }

    @Test
    public void uniqueMethodFallsBackWhenTypesMissing() throws Exception {
        RpcServer server = newServer();
        RpcResponse response = rawCall(server, "unique", null, new Object[]{"hi"});
        assertFalse(response.isHasError());
        assertEquals("unique:hi", response.getValue());
    }

    private static RpcServer newServer() {
        RpcServer server = new RpcServer(new NoopTransportServer(), SERIALIZERS, new DefaultContextMapper());
        server.export(SERVICE, Overloaded.class, new Overloaded() {
            @Override public String echo(String value) { return "string:" + value; }
            @Override public String echo(Integer value) { return "integer:" + value; }
            @Override public String unique(String value) { return "unique:" + value; }
        });
        return server;
    }

    private static RpcResponse rawCall(RpcServer server, String method, String[] parameterTypes, Object[] args)
            throws Exception {
        RpcRequest request = new RpcRequest();
        request.setServiceKey(SERVICE);
        request.setMethodName(method);
        request.setParameterTypeNames(parameterTypes);
        request.setArguments(args);
        final CompletableFuture<Frame> response = new CompletableFuture<Frame>();
        Frame frame = new Frame().setFrameType(FrameType.REQUEST).setSerializeType(SerializeType.HESSIAN2)
                .setBody(SERIALIZERS.get(SerializeType.HESSIAN2).serialize(request))
                .setReplyWriter(response::complete);
        frame.addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, SERVICE);
        frame.addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, method);
        server.getFrameProcessor().accept(frame);
        Frame reply = response.get(3, TimeUnit.SECONDS);
        return SERIALIZERS.get(SerializeType.HESSIAN2).deserialize(reply.getBody(), RpcResponse.class);
    }

    private static final class NoopTransportServer implements TransportServer {
        @Override public void bind(int port, Consumer<Frame> onFrame) { }
        @Override public void shutdownGracefully() { }
        @Override public int boundPort() { return 0; }
        @Override public boolean isActive() { return true; }
    }
}

