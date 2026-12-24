package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.core.DefaultContextMapper;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.core.RpcRequest;
import com.meepio.middleware.rpc.core.RpcServer;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.core.StreamSender;
import com.meepio.middleware.rpc.core.StreamService;
import com.meepio.middleware.rpc.example.api.HelloService;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.stream.StreamHandler;
import com.meepio.middleware.rpc.transport.nativec.NativeResponseWriter;
import com.meepio.middleware.rpc.transport.nativec.NativeTransportFactory;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * server-streaming 流式调用集成测试。
 */
public class RpcStreamTest {

    @Test
    public void testServerStreaming() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        int port = TestPorts.free();
        RpcServer server = new RpcServer(tf.createServer(port), sf, mapper);
        server.setSendBackHook(new NativeResponseWriter());

        String serviceKey = ServiceKeyUtil.build("default", "stream.HelloStream", "1.0.0");
        // Provider：推送 3 条消息后正常返回，由框架自动发送 STREAM_CLOSE
        server.exportStream(serviceKey, new StreamService<HelloService.HelloReq, HelloService.HelloResp>() {
            @Override
            public void handle(HelloService.HelloReq req, StreamSender sender) throws Exception {
                for (int i = 1; i <= 3; i++) {
                    sender.send("msg-" + i + "-to-" + req.getName());
                }
            }
        });

        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(port)
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());
        server.start(port);

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);

        // 构造流式请求
        RpcRequest req = new RpcRequest();
        req.setServiceKey(serviceKey);
        req.setMethodName("handle");
        req.setParameterTypeNames(new String[]{HelloService.HelloReq.class.getName()});
        req.setArguments(new Object[]{new HelloService.HelloReq("streamer")});

        final CountDownLatch complete = new CountDownLatch(1);
        final AtomicInteger received = new AtomicInteger();
        final AtomicReference<String> error = new AtomicReference<String>();

        StreamHandler handler = new StreamHandler() {
            @Override
            public void onOpen(int streamId) {}
            @Override
            public void onData(int sequence, byte[] data) {
                received.incrementAndGet();
            }
            @Override
            public void onComplete() {
                complete.countDown();
            }
            @Override
            public void onError(Throwable cause) {
                error.set(cause.getMessage());
                complete.countDown();
            }
        };

        client.invokeStream(instance, req, InvocationContext.current(), 5000, handler);
        assertTrue("stream not complete in time", complete.await(10, TimeUnit.SECONDS));
        assertEquals(3, received.get());
        assertNull("should no error, but got: " + error.get(), error.get());

        client.close();
        server.getTransportServer().shutdownGracefully();
    }

    @Test
    public void testClientTimeoutSendsStreamReset() throws Exception {
        StaticRegistry registry = new StaticRegistry();
        SerializerFactory sf = new SerializerFactory();
        DefaultContextMapper mapper = new DefaultContextMapper();
        NativeTransportFactory tf = new NativeTransportFactory();

        RpcServer server = new RpcServer(tf.createServer(0), sf, mapper);
        server.setSendBackHook(new NativeResponseWriter());

        String serviceKey = ServiceKeyUtil.build("default", "stream.CancelHello", "1.0.0");
        final CountDownLatch providerCancelled = new CountDownLatch(1);
        final AtomicReference<Throwable> afterCancel = new AtomicReference<Throwable>();
        server.exportStream(serviceKey, new StreamService<HelloService.HelloReq, String>() {
            @Override
            public void handle(HelloService.HelloReq req, StreamSender sender) throws Exception {
                for (int i = 0; i < 500; i++) {
                    if (sender.isCancelled()) {
                        try {
                            sender.send("late");
                        } catch (RuntimeException e) {
                            afterCancel.set(e);
                        } finally {
                            // send 结果写入 afterCancel 后再放行，避免断言先于发送尝试执行。
                            providerCancelled.countDown();
                        }
                        return;
                    }
                    sender.send("tick-" + i);
                    Thread.sleep(10);
                }
                sender.close();
            }
        });

        server.start(0);
        InstanceInfo instance = new InstanceInfo()
                .setServiceKey(serviceKey).setHost("127.0.0.1").setPort(server.getTransportServer().boundPort())
                .setTransportType("native").setWeight(1);
        registry.register(instance, RegisterOptions.defaultInstance());

        RpcClient client = new RpcClient(tf, sf, mapper, SerializeType.HESSIAN2);
        RpcRequest req = new RpcRequest();
        req.setServiceKey(serviceKey);
        req.setMethodName("handle");
        req.setParameterTypeNames(new String[]{HelloService.HelloReq.class.getName()});
        req.setArguments(new Object[]{new HelloService.HelloReq("timeout")});

        final CountDownLatch failed = new CountDownLatch(1);
        final AtomicReference<String> error = new AtomicReference<String>();
        client.invokeStream(instance, req, InvocationContext.current(), 150, new StreamHandler() {
            @Override
            public void onOpen(int streamId) {}
            @Override
            public void onData(int sequence, byte[] data) {}
            @Override
            public void onComplete() {}
            @Override
            public void onError(Throwable cause) {
                error.set(cause.getMessage());
                failed.countDown();
            }
        });

        assertTrue("client did not time out", failed.await(5, TimeUnit.SECONDS));
        assertTrue("expected timeout error, got: " + error.get(),
                error.get() != null && error.get().contains("timeout"));
        assertTrue("provider was not cancelled", providerCancelled.await(5, TimeUnit.SECONDS));
        assertTrue("send after cancel should fail, got: " + afterCancel.get(),
                afterCancel.get() instanceof com.meepio.middleware.rpc.RpcException);
        assertEquals("stream cancelled by client", afterCancel.get().getMessage());

        client.close();
        server.getTransportServer().shutdownGracefully();
    }
}
