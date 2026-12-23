package com.meepio.middleware.rpc.cluster;

/**
 * 调用级选项（超时、重试、容错策略等）。
 */
public class InvocationOptions {

    private long timeoutMillis = 500;
    private int retries = 0;
    private String cluster = "failfast";
    private String loadBalance = "random";

    public long getTimeoutMillis() { return timeoutMillis; }
    public InvocationOptions setTimeoutMillis(long v) { this.timeoutMillis = v; return this; }

    public int getRetries() { return retries; }
    public InvocationOptions setRetries(int v) { this.retries = v; return this; }

    public String getCluster() { return cluster; }
    public InvocationOptions setCluster(String v) { this.cluster = v; return this; }

    public String getLoadBalance() { return loadBalance; }
    public InvocationOptions setLoadBalance(String v) { this.loadBalance = v; return this; }

    public static InvocationOptions defaults() {
        return new InvocationOptions();
    }
}
