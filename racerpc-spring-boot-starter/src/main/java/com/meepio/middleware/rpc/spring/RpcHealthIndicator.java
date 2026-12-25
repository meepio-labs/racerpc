package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.core.Readiness;
import com.meepio.middleware.rpc.core.RpcServer;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * 把 Provider 就绪状态发布到 Actuator 健康检查。
 * <p>
 * 就绪条件是监听端口已绑定且未进入摘流。应用里没有 Provider（纯 Consumer）时
 * 始终返回 UP，避免健康检查导致实例被误摘流量。详见 {@link Readiness}。
 */
public class RpcHealthIndicator implements HealthIndicator {

    private final RpcServer server;

    RpcHealthIndicator(RpcServer server) {
        this.server = server;
    }

    @Override
    public Health health() {
        if (!server.hasStarted()) {
            return Health.up().withDetail("state", "no-provider").build();
        }
        Readiness readiness = server.readiness();
        Health.Builder builder = readiness.isReady() ? Health.up() : Health.outOfService();
        return builder
                .withDetail("state", readiness.getReason())
                .withDetail("port", readiness.getBoundPort())
                .withDetail("draining", readiness.isDraining())
                .withDetail("inFlight", readiness.getInFlight())
                .build();
    }
}
