package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/**
 * 验证集群容错在成功、失败、同步异常三种路径上都正确释放活跃计数。
 */
public class TrackedInvocationTest {

    private static final String SERVICE_KEY = "default/demo.EchoService:1.0.0";
    private static final InstanceInfo INSTANCE = new InstanceInfo()
            .setServiceKey(SERVICE_KEY).setHost("127.0.0.1").setPort(18888);

    private final List<InstanceInfo> invokers = Arrays.asList(INSTANCE);
    private final RecordingLoadBalance loadBalance = new RecordingLoadBalance();
    private final Invocation invocation = new Invocation(SERVICE_KEY, "echo", new Class<?>[0], new Object[0],
            new InvocationContext(), false, InvocationOptions.defaults());

    @Test
    public void successfulCallStartsAndEndsOnce() {
        new FailfastClusterInvoker(loadBalance)
                .invoke(invokers, invocation, (instance, inv) -> CompletableFuture.completedFuture("ok"));

        assertEquals(Arrays.asList("start", "end"), loadBalance.events);
    }

    @Test
    public void failedCallStartsAndEndsOnce() {
        new FailfastClusterInvoker(loadBalance).invoke(invokers, invocation, (instance, inv) -> {
            CompletableFuture<Object> future = new CompletableFuture<Object>();
            future.completeExceptionally(new RpcException(RpcErrorCode.NETWORK, "boom"));
            return future;
        });

        assertEquals(Arrays.asList("start", "end"), loadBalance.events);
    }

    @Test
    public void synchronousFailureStillEndsCall() {
        try {
            new FailfastClusterInvoker(loadBalance).invoke(invokers, invocation, (instance, inv) -> {
                throw new IllegalStateException("boom");
            });
            fail("expected failure");
        } catch (IllegalStateException expected) {
            assertEquals("boom", expected.getMessage());
        }

        assertEquals(Arrays.asList("start", "end"), loadBalance.events);
    }

    private static final class RecordingLoadBalance implements LoadBalance {

        private final List<String> events = new ArrayList<String>();

        @Override
        public InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation) {
            return invokers == null || invokers.isEmpty() ? null : invokers.get(0);
        }

        @Override
        public void onCallStart(InstanceInfo instance, Invocation invocation) {
            events.add("start");
        }

        @Override
        public void onCallEnd(InstanceInfo instance, Invocation invocation) {
            events.add("end");
        }

        @Override
        public String type() {
            return "recording";
        }
    }
}
