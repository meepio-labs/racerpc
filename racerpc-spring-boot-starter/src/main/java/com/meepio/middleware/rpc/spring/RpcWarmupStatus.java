package com.meepio.middleware.rpc.spring;

/**
 * 消费端启动预热状态（供日志、就绪探针读取）。
 */
public class RpcWarmupStatus {

    /** 预热状态机。 */
    public enum State {
        /** 尚未开始。 */
        PENDING,
        /** 正在预热。 */
        RUNNING,
        /** 全部成功。 */
        DONE,
        /** 部分失败（降级可用）。 */
        DEGRADED,
        /** 全部失败。 */
        FAILED
    }

    private volatile State state = State.PENDING;
    private volatile int attempted;
    private volatile int succeeded;
    private volatile int failed;

    public State getState() { return state; }
    public int getAttempted() { return attempted; }
    public int getSucceeded() { return succeeded; }
    public int getFailed() { return failed; }

    /** 预热流程是否已结束（成功/降级/失败均算结束）。 */
    public boolean isDone() {
        return state == State.DONE || state == State.DEGRADED || state == State.FAILED;
    }

    /** 标记开始预热。 */
    public void markRunning() {
        this.state = State.RUNNING;
    }

    /** 标记预热结束并记录统计。 */
    public void markFinished(int attempted, int succeeded, int failed) {
        this.attempted = attempted;
        this.succeeded = succeeded;
        this.failed = failed;
        if (attempted == 0 || failed == 0) {
            this.state = State.DONE;
        } else if (succeeded == 0) {
            this.state = State.FAILED;
        } else {
            this.state = State.DEGRADED;
        }
    }

    /** 跳过/不含预热目标时直接标记完成。 */
    public void markSkipped() {
        this.state = State.DONE;
    }
}

