package com.meepio.middleware.rpc.transport.thrift;

import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.protocol.*;
import com.meepio.middleware.rpc.serialize.Serializer;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufOutputStream;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TConfiguration;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.*;
import org.apache.thrift.transport.*;
import java.lang.reflect.Method;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/** The socket carries one standard Thrift message per TFramedTransport frame. */
final class ThriftDispatch {
    private static final int MAX = ProtocolConstants.MAX_BODY_LENGTH;
    private final AtomicLong ids = new AtomicLong();
    private final SerializerFactory serializers = new SerializerFactory();
    private volatile Map<String, Map<String, Binding>> services = Collections.emptyMap();

    synchronized boolean export(String key, Class<?> api) {
        Map<String, Binding> methods = new HashMap<>();
        Set<String> seen = new HashSet<>();
        Set<String> overloaded = new HashSet<>();
        for (Method method : api.getMethods()) {
            String name = method.getName();
            if (!seen.add(name)) overloaded.add(name);
            ThriftMethod contract = method.getAnnotation(ThriftMethod.class);
            if (contract == null) continue;
            if (contract.envelope() == SerializeType.JSON) {
                throw new IllegalArgumentException("Thrift bindings require HESSIAN2 or PROTOBUF envelopes");
            }
            try {
                methods.put(name, new Binding(key, contract.value().getConstructor().newInstance(),
                        serializers.get(contract.envelope())));
            } catch (ReflectiveOperationException e) {
                throw new IllegalArgumentException("Cannot create Thrift codec for " + method, e);
            }
        }
        if (methods.isEmpty()) return false;
        if (!Collections.disjoint(methods.keySet(), overloaded)) {
            throw new IllegalArgumentException("Overloaded Thrift method in " + api.getName());
        }
        String service = api.getSimpleName();
        Map<String, Map<String, Binding>> next = new HashMap<>(services);
        if (next.put(service, methods) != null) throw new IllegalArgumentException("Duplicate Thrift service " + service);
        services = next;
        return true;
    }

    void receive(ChannelHandlerContext ctx, byte[] payload, Consumer<Frame> processor) throws TException {
        if (payload.length == 0) throw new TProtocolException("Empty Thrift frame");
        boolean compact = payload[0] == (byte) 0x82; // TCompactProtocol protocol identifier
        TMemoryInputTransport memory = new TMemoryInputTransport(new TConfiguration(MAX, MAX, 64), payload);
        TProtocol input = protocol(memory, compact);
        TMessage call = input.readMessageBegin();
        int separator = call.name.indexOf(':');
        String method = call.name.substring(separator + 1);
        Reply reply = new Reply(ctx, compact, method, call.seqid);
        if (call.type == TMessageType.ONEWAY) {
            // Oneway has no reply on the wire. Never send a reply that poisons the next call.
            ctx.close();
            return;
        }
        if (call.type != TMessageType.CALL) {
            reply.error(TApplicationException.INVALID_MESSAGE_TYPE, "Expected a Thrift CALL");
            return;
        }
        Map<String, Map<String, Binding>> routes = services;
        Map<String, Binding> service = null;
        if (separator >= 0) {
            service = routes.get(call.name.substring(0, separator));
        } else if (routes.size() == 1) {
            service = routes.values().iterator().next();
        }
        Binding binding = service == null ? null : service.get(method);
        if (binding == null) {
            reply.error(TApplicationException.UNKNOWN_METHOD,
                    "Unknown Thrift method or missing multiplexed service name: " + call.name);
            return;
        }

        byte[] body;
        try {
            RpcRequest request = new RpcRequest();
            request.setServiceKey(binding.key);
            request.setMethodName(method);
            request.setArguments(binding.codec.readArguments(input));
            input.readMessageEnd();
            if (memory.getBytesRemainingInBuffer() != 0) throw new TProtocolException("Trailing Thrift data");
            body = binding.serializer.serialize(request);
            ProtocolConstants.checkBodyLength(body.length);
        } catch (TException | RuntimeException e) {
            reply.error(TApplicationException.PROTOCOL_ERROR, "Invalid arguments for " + method);
            return;
        }
        Frame frame = new Frame().setFrameType(FrameType.REQUEST).setRequestId(ids.incrementAndGet())
                .setSerializeType(binding.serializer.type()).setBody(body)
                .addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, binding.key)
                .addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, method)
                .setReplyWriter(response -> reply.complete(binding, response));
        processor.accept(frame.setInboundConnection(ctx.channel()).setInboundProtocol("thrift"));
    }

    private static TProtocol protocol(TTransport transport, boolean compact) {
        return compact ? new TCompactProtocol(transport, MAX, MAX) : new TBinaryProtocol(transport, MAX, MAX);
    }

    private static final class Binding {
        final String key;
        final ThriftMethodCodec codec;
        final Serializer serializer;

        Binding(String key, ThriftMethodCodec codec, Serializer serializer) {
            this.key = key;
            this.codec = codec;
            this.serializer = serializer;
        }
    }

    private interface Output {
        void write(TProtocol protocol) throws TException;
    }

    private static final class Reply {
        final ChannelHandlerContext ctx;
        final boolean compact;
        final String method;
        final int seqid;

        Reply(ChannelHandlerContext ctx, boolean compact, String method, int seqid) {
            this.ctx = ctx;
            this.compact = compact;
            this.method = method;
            this.seqid = seqid;
        }

        void complete(Binding binding, Frame frame) {
            try {
                RpcResponse response = binding.serializer.deserialize(frame.getBody(), RpcResponse.class);
                if (response.isHasError()) {
                    error(TApplicationException.INTERNAL_ERROR, response.getErrorCode() + ": " + response.getErrorMessage());
                } else {
                    send(TMessageType.REPLY, out -> binding.codec.writeResult(out, response.getValue()));
                }
            } catch (TException | RuntimeException e) {
                error(TApplicationException.INTERNAL_ERROR, "Cannot encode Thrift result for " + method);
            }
        }

        void error(int code, String message) {
            try {
                send(TMessageType.EXCEPTION, new TApplicationException(code, message)::write);
            } catch (TException | RuntimeException e) {
                ctx.close();
            }
        }

        void send(byte type, Output body) throws TException {
            if (!ctx.channel().isActive()) return;
            ByteBuf bytes = ctx.alloc().buffer(256, MAX + 4);
            try {
                bytes.writeInt(0);
                TProtocol out = protocol(new TIOStreamTransport(new ByteBufOutputStream(bytes)), compact);
                out.writeMessageBegin(new TMessage(method, type, seqid));
                body.write(out);
                out.writeMessageEnd();
                bytes.setInt(0, bytes.readableBytes() - 4);
            } catch (Throwable failure) {
                bytes.release();
                throw failure;
            }
            ctx.writeAndFlush(bytes).addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
        }
    }
}
