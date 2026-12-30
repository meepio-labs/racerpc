package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.core.RegistryDiscovery;
import com.meepio.middleware.rpc.core.RpcClient;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 消费端启动预热（{@code rpc.consumer.warmup.*}）：
 * <ul>
 *   <li>应用就绪后异步执行，不阻塞启动；</li>
 *   <li>为每个 {@code @RpcReferenced} 的 serviceKey 注册注册中心视图监听（实例变更时联动连接管理）并预订阅；</li>
 *   <li>对当前快照实例调用 {@link RpcClient#warmup} 提前建连；</li>
 *   <li>结果写入 {@link RpcWarmupStatus}，供日志与（可选）就绪探针读取。</li>
 * </ul>
 */
public class RpcWarmupRunner implements ApplicationListener<ApplicationReadyEvent>, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RpcWarmupRunner.class);

    private final RegistryDiscovery discovery;
    private final RpcClient client;
    private final RpcWarmupStatus status;
    private final RpcProperties props;
    private final RpcReferencedBeanPostProcessor referenced;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(new ThreadFactory() {
        private final AtomicInteger seq = new AtomicInteger();
        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, "rpc-consumer-warmup-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        }
    });

    public RpcWarmupRunner(RegistryDiscovery discovery, RpcClient client, RpcWarmupStatus status,
                           RpcProperties props, RpcReferencedBeanPostProcessor referenced) {
        this.discovery = discovery;
        this.client = client;
        this.status = status;
        this.props = props;
        this.referenced = referenced;
    }

    @Override
    public void onApplicationEvent(ApplicationReadyEvent event) {
        if (!props.getConsumer().getWarmup().isEnabled()) {
            status.markSkipped();
            return;
        }
        executor.execute(this::warm);
    }

    private void warm() {
        RpcProperties.WarmupProps warmup = props.getConsumer().getWarmup();
        try {
            Set<String> keys = referenced.getReferencedServiceKeys();
            if (keys.isEmpty()) {
                status.markSkipped();
                return;
            }
            status.markRunning();
            long jitter = warmup.getJitterMs();
            if (jitter > 0) {
                RandomJitter.sleepUpTo(jitter);
            }
            List<InstanceInfo> instances = new ArrayList<InstanceInfo>();
            for (String serviceKey : keys) {
                final String key = serviceKey;
                try {
                    discovery.addViewListener(key, list -> client.onServiceView(key, list));
                    instances.addAll(discovery.prewarm(key));
                } catch (RuntimeException e) {
                    log.warn("rpc warmup discover failed for {}: {}", key, e.getMessage());
                }
            }
            RpcClient.WarmupReport report = client.warmup(instances, warmup.getConcurrency(), warmup.getTimeoutMs());
            status.markFinished(report.getAttempted(), report.getSucceeded(), report.getFailed());
            log.info("rpc consumer warmup finished: {}", report);
        } catch (RuntimeException e) {
            status.markFinished(0, 0, 1);
            log.warn("rpc consumer warmup failed", e);
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    /** 预热开始前的随机抖动，避免多实例同时启动时集中建连。 */
    static final class RandomJitter {
        private RandomJitter() {
        }

        static void sleepUpTo(long maxMillis) {
            if (maxMillis <= 0) return;
            long delay = ThreadLocalRandom.current().nextLong(maxMillis + 1);
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}

