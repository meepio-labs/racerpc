package com.meepio.middleware.rpc.core;

/**
 * Provider 就绪状态快照。
 * <p>
 * 就绪（ready）表示实例同时满足两个条件：监听端口已绑定、且没有进入摘流。
 * K8s readiness 探针、注册中心摘流和负载均衡都应以这个状态为准，
 * 避免把“进程活着但端口没起来”或“正在下线”的实例当成可接流量。
 */
public final class Readiness {

    private final boolean ready;
    private final boolean listening;
    private final boolean draining;
    private final int boundPort;
    private final int inFlight;

    Readiness(boolean ready, boolean listening, boolean draining, int boundPort, int inFlight) {
        this.ready = ready;
        this.listening = listening;
        this.draining = draining;
        this.boundPort = boundPort;
        this.inFlight = inFlight;
    }

    /** 可接新流量：端口已绑定且未摘流。 */
    public boolean isReady() {
        return ready;
    }

    /** 传输层监听器是否存活。 */
    public boolean isListening() {
        return listening;
    }

    /** 是否已进入优雅下线流程。 */
    public boolean isDraining() {
        return draining;
    }

    /** 已绑定的端口，未绑定时为 -1。 */
    public int getBoundPort() {
        return boundPort;
    }

    /** 当前在途请求数，摘流等待期间用它判断是否排空。 */
    public int getInFlight() {
        return inFlight;
    }

    /** 状态说明，直接出现在健康检查详情与日志里。 */
    public String getReason() {
        if (draining) {
            return "draining";
        }
        if (!listening) {
            return "listener-not-bound";
        }
        return "serving";
    }

    @Override
    public String toString() {
        return "Readiness{ready=" + ready + ", listening=" + listening + ", draining=" + draining
                + ", port=" + boundPort + ", inFlight=" + inFlight + '}';
    }
}
