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
import java.util.concurrent.ExecutionException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class FailoverClusterInvokerTest {

    private static final String SERVICE_KEY = "default/demo.EchoService:1.0.0";

    private final List<InstanceInfo> invokers = Arrays.asList(
            new InstanceInfo().setServiceKey(SERVICE_KEY).setHost("127.0.0.1").setPort(18881),
            new InstanceInfo().setServiceKey(SERVICE_KEY).setHost("127.0.0.1").setPort(18882));

    @Test
    public void retrySkipsFailedInstance() throws Exception {
        List<String> attempts = new ArrayList<String>();
        FailoverClusterInvoker invoker = new FailoverClusterInvoker(new RandomLoadBalance());

        Object value = invoker.invoke(invokers, invocation(2, true), (instance, inv) -> {
            attempts.add(instance.address());
            return attempts.size() == 1 ? failed(RpcErrorCode.NETWORK) : completed("ok");
        }).get();

        assertEquals("ok", value);
        assertEquals(2, attempts.size());
        assertNotEquals("retry should switch instance", attempts.get(0), attempts.get(1));
    }

    @Test
    public void reusesInstancesAfterAllHaveFailed() {
        List<String> attempts = new ArrayList<String>();
        FailoverClusterInvoker invoker = new FailoverClusterInvoker(new RandomLoadBalance());

        try {
            invoker.invoke(invokers, invocation(2, true), (instance, inv) -> {
                attempts.add(instance.address());
                return failed(RpcErrorCode.NETWORK);
            }).get();
            fail("expected failure");
        } catch (Exception e) {
            assertEquals(RpcErrorCode.NETWORK, rpcException(e).getCode());
        }

        assertEquals(3, attempts.size());
        assertNotEquals(attempts.get(0), attempts.get(1));
    }

    @Test
    public void nonRetryableErrorStopsImmediately() {
        List<String> attempts = new ArrayList<String>();
        FailoverClusterInvoker invoker = new FailoverClusterInvoker(new RandomLoadBalance());

        try {
            invoker.invoke(invokers, invocation(2, true), (instance, inv) -> {
                attempts.add(instance.address());
                return failed(RpcErrorCode.LIMIT);
            }).get();
            fail("expected failure");
        } catch (Exception e) {
            assertEquals(RpcErrorCode.LIMIT, rpcException(e).getCode());
        }

        assertEquals(1, attempts.size());
    }

    @Test
    public void nonIdempotentCallIsNotRetried() {
        List<String> attempts = new ArrayList<String>();
        FailoverClusterInvoker invoker = new FailoverClusterInvoker(new RandomLoadBalance());

        try {
            invoker.invoke(invokers, invocation(2, false), (instance, inv) -> {
                attempts.add(instance.address());
                return failed(RpcErrorCode.NETWORK);
            }).get();
            fail("expected failure");
        } catch (Exception e) {
            assertEquals(RpcErrorCode.NETWORK, rpcException(e).getCode());
        }

        assertEquals(1, attempts.size());
    }

    @Test
    public void singleInstanceIsRetriedOnSameAddress() {
        List<String> attempts = new ArrayList<String>();
        FailoverClusterInvoker invoker = new FailoverClusterInvoker(new RandomLoadBalance());
        List<InstanceInfo> single = Arrays.asList(invokers.get(0));

        try {
            invoker.invoke(single, invocation(1, true), (instance, inv) -> {
                attempts.add(instance.address());
                return failed(RpcErrorCode.NETWORK);
            }).get();
            fail("expected failure");
        } catch (Exception e) {
            assertEquals(RpcErrorCode.NETWORK, rpcException(e).getCode());
        }

        assertEquals(2, attempts.size());
        assertEquals(attempts.get(0), attempts.get(1));
    }

    private static Invocation invocation(int retries, boolean idempotent) {
        return new Invocation(SERVICE_KEY, "echo", new Class<?>[0], new Object[0],
                new InvocationContext(), false, InvocationOptions.defaults().setRetries(retries),
                idempotent);
    }

    private static CompletableFuture<Object> failed(RpcErrorCode code) {
        CompletableFuture<Object> future = new CompletableFuture<Object>();
        future.completeExceptionally(new RpcException(code, "boom"));
        return future;
    }

    private static CompletableFuture<Object> completed(Object value) {
        return CompletableFuture.completedFuture(value);
    }

    private static RpcException rpcException(Throwable error) {
        Throwable current = error;
        while (current != null && !(current instanceof RpcException)) {
            current = current.getCause();
        }
        assertTrue("expected RpcException in cause chain", current != null);
        return (RpcException) current;
    }
}
