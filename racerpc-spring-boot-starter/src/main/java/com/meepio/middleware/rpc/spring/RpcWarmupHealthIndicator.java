package com.meepio.middleware.rpc.spring;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * 消费端预热就绪探针：仅在 {@code rpc.consumer.warmup.health-gate=true} 时生效，
 * 预热未完成返回 OUT_OF_SERVICE（不让流量进入）；否则始终 UP。
 */
public class RpcWarmupHealthIndicator implements HealthIndicator {

    private final RpcWarmupStatus status;
    private final boolean gate;

    public RpcWarmupHealthIndicator(RpcWarmupStatus status, boolean gate) {
        this.status = status;
        this.gate = gate;
    }

    @Override
    public Health health() {
        Health.Builder builder = (!gate || status.isDone()) ? Health.up() : Health.outOfService();
        return builder
                .withDetail("state", status.getState().name())
                .withDetail("attempted", status.getAttempted())
                .withDetail("succeeded", status.getSucceeded())
                .withDetail("failed", status.getFailed())
                .build();
    }
}

