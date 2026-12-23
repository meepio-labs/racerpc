package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Failover：仅幂等方法的网络或超时错误允许按配置重试。
 */
public class FailoverClusterInvoker implements ClusterInvoker {

    private final LoadBalance loadBalance;

    public FailoverClusterInvoker(LoadBalance loadBalance) {
        this.loadBalance = loadBalance;
    }

    @Override
    public CompletableFuture<Object> invoke(List<InstanceInfo> invokers,
                                            Invocation invocation,
                                            InvocationAction action) {
        if (invokers == null || invokers.isEmpty()) {
            CompletableFuture<Object> f = new CompletableFuture<Object>();
            f.completeExceptionally(new RpcException(RpcErrorCode.NO_PROVIDER,
                    "no provider for " + invocation.getServiceKey()));
            return f;
        }
        int retries = invocation.isIdempotent() ? Math.max(0, invocation.getOptions().getRetries()) : 0;
        long maxAttempts = (long) retries + 1;

        CompletableFuture<Object> result = new CompletableFuture<Object>();
        tryOnce(invokers, invocation, action, 0, maxAttempts, null, result);
        return result;
    }

    private void tryOnce(List<InstanceInfo> invokers, Invocation invocation, InvocationAction action,
                         long attempt, long maxAttempts, Throwable lastError,
                         CompletableFuture<Object> result) {
        if (attempt >= maxAttempts) {
            result.completeExceptionally(lastError != null ? lastError
                    : new RpcException(RpcErrorCode.UNKNOWN, "failover exhausted"));
            return;
        }
        InstanceInfo selected = loadBalance.select(invokers, invocation);
        if (selected == null) {
            result.completeExceptionally(new RpcException(RpcErrorCode.NO_PROVIDER,
                    "no provider for " + invocation.getServiceKey()));
            return;
        }
        action.doInvoke(selected, invocation).whenComplete((resp, err) -> {
            if (err == null) {
                result.complete(resp);
            } else if (isRetryable(err)) {
                tryOnce(invokers, invocation, action, attempt + 1, maxAttempts, err, result);
            } else {
                result.completeExceptionally(err);
            }
        });
    }

    private static boolean isRetryable(Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) {
            error = error.getCause();
        }
        if (!(error instanceof RpcException)) return false;
        RpcErrorCode code = ((RpcException) error).getCode();
        return code == RpcErrorCode.NETWORK || code == RpcErrorCode.TIMEOUT;
    }

    @Override
    public String type() {
        return "failover";
    }
}
