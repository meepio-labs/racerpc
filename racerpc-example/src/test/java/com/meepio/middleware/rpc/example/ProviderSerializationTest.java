package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcResponse;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import org.junit.Test;
import org.springframework.beans.BeansException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.Assert.*;

public class ProviderSerializationTest {
    public interface Ping {
        String ping();
    }

    private void configure(AnnotationConfigApplicationContext context, String allowedTypes) {
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("provider",
                Collections.singletonMap("rpc.serialize.allowed-types", allowedTypes)));
        context.register(RpcAutoConfiguration.class);
        context.refresh();
    }

    @Test
    public void invalidOrEmptyListFailsAtStartup() {
        for (String value : new String[]{"", "JSON,TYPO"}) {
            try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
                assertThrows(BeansException.class, () -> configure(ctx, value));
            }
        }
    }

    @Test
    public void providerChecksFramesBeforeFilterAndKeepsConnectionUsable() throws Exception {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            configure(ctx, "JSON");
            RpcServer server = ctx.getBean(RpcServer.class);
            SerializerFactory serializers = ctx.getBean(SerializerFactory.class);
            assertEquals(SerializeType.HESSIAN2, serializers.getDefaultType());
            server.export("svc", Ping.class, (Ping) () -> "pong");
            Consumer<Frame> processor = server.getFrameProcessor();
            AtomicInteger passedFilter = new AtomicInteger();
            server.start(0, frame -> {
                passedFilter.incrementAndGet();
                processor.accept(frame);
            });
            try {
                InstanceInfo address = new InstanceInfo().setHost("127.0.0.1").setPort(server.getTransportServer().boundPort());
                Transport transport = ctx.getBean(TransportFactory.class).createClient(address);
                try {
                    BlockingQueue<Frame> replies = new LinkedBlockingQueue<>();
                    transport.onFrame(replies::add);
                    RpcRequest ping = new RpcRequest();
                    ping.setServiceKey("svc");
                    ping.setMethodName("ping");

                    Frame protobuf = new Frame().setFrameType(FrameType.REQUEST).setSerializeType(SerializeType.PROTOBUF)
                            .setRequestId(1).setStreamId(1).setBody(serializers.get(SerializeType.PROTOBUF).serialize(ping));
                    transport.send(protobuf);
                    Frame rejected = replies.poll(5, TimeUnit.SECONDS);
                    assertNotNull(rejected);
                    assertEquals(1L, rejected.getRequestId());
                    assertEquals(FrameType.RESPONSE, rejected.getFrameType());
                    RpcResponse error = serializers.get(rejected.getSerializeType()).deserialize(rejected.getBody(), RpcResponse.class);
                    assertEquals(RpcErrorCode.SERIALIZE.name(), error.getErrorCode());

                    transport.send(protobuf.response(FrameType.STREAM_OPEN).setStreamId(2).setRequestId(2).setBody(protobuf.getBody()));
                    Frame reset = replies.poll(5, TimeUnit.SECONDS);
                    assertNotNull(reset);
                    assertEquals(FrameType.STREAM_RST, reset.getFrameType());
                    assertEquals(2, reset.getStreamId());
                    assertTrue(reset.getAttachment("error").contains("PROTOBUF"));
                    assertEquals(0, passedFilter.get());

                    transport.send(new Frame().setFrameType(FrameType.REQUEST).setRequestId(3).setSerializeType(SerializeType.JSON)
                            .setBody(serializers.get(SerializeType.JSON).serialize(ping)));
                    Frame accepted = replies.poll(5, TimeUnit.SECONDS);
                    assertNotNull(accepted);
                    assertEquals(3L, accepted.getRequestId());
                    assertEquals("pong", serializers.get(SerializeType.JSON).deserialize(accepted.getBody(), RpcResponse.class).getValue());
                    assertEquals(1, passedFilter.get());
                } finally {
                    transport.close();
                }
            } finally {
                server.getTransportServer().shutdownGracefully();
            }
        }
    }
}
