package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.Registry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Provider 优雅上下线管理器。
 * <p>
 * 上线：register + start。
 * 下线（优雅摘流）：
 *   1) markDraining —— 立即拒绝新入站请求，回写 NETWORK 错误让 Consumer Failover；
 *   2) unregister —— 从注册中心摘除，通知 Consumer 停止往本实例发新请求（已有长连接的请求不受影响）；
 *   3) 等待 inFlight 归零（带超时兜底），让在途请求处理完；
 *   4) shutdownGracefully —— 关闭传输层。
 * <p>
 * 注意：步骤 1/2 的顺序——先 markDraining 再 unregister，能避免 unregister 通知延迟期间
 * Consumer 仍发新请求进来。markDraining 保证即使发进来也立即拒绝，不污染业务。
 */
public class LifecycleManager {

    private static final Logger log = LoggerFactory.getLogger(LifecycleManager.class);

    private final RpcServer server;
    private final Registry registry;
    private final InstanceInfo selfInstance;
    private final long drainTimeoutMillis;

    public LifecycleManager(RpcServer server, Registry registry, InstanceInfo selfInstance,
                            long drainTimeoutMillis) {
        this.server = server;
        this.registry = registry;
        this.selfInstance = selfInstance;
        this.drainTimeoutMillis = drainTimeoutMillis;
    }

    /** 上线：注册实例 + 启动服务端 */
    public void online(int port) {
        server.start(port);
        try {
            registry.register(selfInstance, com.meepio.middleware.rpc.registry.RegisterOptions.defaultInstance());
            log.info("provider online: {} on port {}", selfInstance.address(), port);
        } catch (Exception e) {
            log.error("register failed during online, instance={}", selfInstance, e);
            throw new RuntimeException(e);
        }
    }

    /**
     * 优雅下线：markDraining → unregister → 等在途归零 → 关闭传输。
     * @return inFlight 是否在超时前归零
     */
    public boolean offline() {
        return offline(server, registry, java.util.Collections.singletonList(selfInstance), drainTimeoutMillis);
    }

    /** 多个服务共享监听端口，先全部摘除，再排空并关闭一次。 */
    public static boolean offline(RpcServer server, Registry registry, Iterable<InstanceInfo> instances,
                                  long drainTimeoutMillis) {
        server.markDraining();
        for (InstanceInfo instance : instances) {
            try {
                registry.unregister(instance);
            } catch (Exception e) {
                log.warn("unregister failed during offline, instance={}", instance, e);
            }
        }

        boolean drained = waitForDrain(server, drainTimeoutMillis);
        if (!drained) log.warn("drain timeout, inFlight={} remaining", server.getInFlight());
        server.shutdownGracefully();
        return drained;
    }

    private static boolean waitForDrain(RpcServer server, long timeoutMillis) {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            if (server.getInFlight() <= 0) {
                return true;
            }
            try {
                TimeUnit.MILLISECONDS.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return server.getInFlight() <= 0;
            }
        }
        return server.getInFlight() <= 0;
    }

    /** 当前是否处于摘流状态 */
    public boolean isDraining() {
        return server.isDraining();
    }
}
