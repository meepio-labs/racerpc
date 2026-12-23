package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Failover：仅幂等方法的网络或超时错误允许按配置重试。
 * <p>
 * 每次重试优先选择本次调用中尚未失败的实例；全部实例都失败过后放开排除，允许重新使用。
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
        Set<String> attempted = new HashSet<String>();
        tryOnce(invokers, invocation, action, 0, maxAttempts, null, result, attempted);
        return result;
    }

    private void tryOnce(List<InstanceInfo> invokers, Invocation invocation, InvocationAction action,
                         long attempt, long maxAttempts, Throwable lastError,
                         CompletableFuture<Object> result, Set<String> attempted) {
        if (attempt >= maxAttempts) {
            result.completeExceptionally(lastError != null ? lastError
                    : new RpcException(RpcErrorCode.UNKNOWN, "failover exhausted"));
            return;
        }
        if (attempted.size() >= invokers.size()) {
            // 所有实例都失败过，放开排除，允许在已失败实例上继续重试
            attempted.clear();
        }
        InstanceInfo selected = loadBalance.select(invokers, invocation, attempted);
        if (selected == null) {
            selected = loadBalance.select(invokers, invocation);
        }
        if (selected == null) {
            result.completeExceptionally(new RpcException(RpcErrorCode.NO_PROVIDER,
                    "no provider for " + invocation.getServiceKey()));
            return;
        }
        attempted.add(selected.address());
        TrackedInvocation.invoke(loadBalance, selected, invocation, action).whenComplete((resp, err) -> {
            if (err == null) {
                result.complete(resp);
            } else if (isRetryable(err)) {
                tryOnce(invokers, invocation, action, attempt + 1, maxAttempts, err, result, attempted);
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
