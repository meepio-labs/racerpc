package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.nio.charset.Charset;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 一致性哈希负载均衡：同一组参数固定落到同一实例，适合缓存、分片这类有状态调用。
 * <p>
 * 每个实例在环上占 160 个虚拟节点，哈希算法为 MD5，与 JVM 版本无关，可跨进程稳定复现。
 * 参数按 {@code toString()} 参与哈希，自定义类型需要提供稳定实现；数组按内容参与哈希。
 * 实例权重不参与哈希分布。
 * <p>
 * 哈希环按实例地址与权重生成快照，集合内容不变时复用，实例列表顺序变化不会触发重建。
 */
public class ConsistentHashLoadBalance implements LoadBalance {

    private static final int REPLICA_NUMBER = 160;
    private static final String HASH_ALGORITHM = "MD5";
    private static final Charset UTF_8 = Charset.forName("UTF-8");

    /** MD5 实例不是线程安全的，按线程复用，避免每次哈希都重新创建。 */
    private static final ThreadLocal<MessageDigest> DIGEST = new ThreadLocal<MessageDigest>() {
        @Override
        protected MessageDigest initialValue() {
            try {
                return MessageDigest.getInstance(HASH_ALGORITHM);
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("hash algorithm unavailable: " + HASH_ALGORITHM, e);
            }
        }
    };

    private final ConcurrentMap<String, Selector> selectors = new ConcurrentHashMap<String, Selector>();

    @Override
    public InstanceInfo select(List<InstanceInfo> invokers, Invocation invocation) {
        if (invokers == null || invokers.isEmpty()) {
            return null;
        }
        if (invokers.size() == 1) {
            return invokers.get(0);
        }
        String methodKey = invocation.getServiceKey() + "." + invocation.getMethodName();
        // compute 保证同一方法的哈希环原子替换：并发重建时不会用旧环覆盖新环。
        Selector selector = selectors.compute(methodKey, (key, current) ->
                current != null && current.matches(invokers) ? current : new Selector(invokers));
        return selector.select(buildKey(invocation));
    }

    @Override
    public String type() {
        return "consistenthash";
    }

    /** 方法签名 + 参数值：同参数稳定命中同一节点。 */
    private static String buildKey(Invocation invocation) {
        StringBuilder key = new StringBuilder(String.valueOf(invocation.getMethodName()));
        Class<?>[] paramTypes = invocation.getParamTypes();
        if (paramTypes != null) {
            for (Class<?> type : paramTypes) {
                key.append(',').append(type == null ? "" : type.getName());
            }
        }
        Object[] args = invocation.getArgs();
        if (args != null) {
            for (Object arg : args) {
                key.append(',').append(argumentKey(arg));
            }
        }
        return key.toString();
    }

    /** 数组按内容参与哈希，普通对象仍依赖各自稳定的 toString 实现。 */
    private static String argumentKey(Object arg) {
        return arg != null && arg.getClass().isArray()
                ? Arrays.deepToString(new Object[]{arg})
                : String.valueOf(arg);
    }

    private static long hash(String key) {
        MessageDigest digest = DIGEST.get();
        digest.reset();
        byte[] bytes = digest.digest(key.getBytes(UTF_8));
        return ((long) (bytes[3] & 0xFF) << 24)
                | ((long) (bytes[2] & 0xFF) << 16)
                | ((long) (bytes[1] & 0xFF) << 8)
                | (bytes[0] & 0xFF);
    }

    private static final class Selector {

        /** 构建时的实例快照：地址 -> 权重，用于判断当前实例集合是否仍然适用。 */
        private final Map<String, Double> weights;
        private final TreeMap<Long, InstanceInfo> ring = new TreeMap<Long, InstanceInfo>();

        private Selector(List<InstanceInfo> invokers) {
            this.weights = new HashMap<String, Double>(invokers.size() * 2);
            for (InstanceInfo instance : invokers) {
                weights.put(instance.address(), instance.getWeight());
                for (int replica = 0; replica < REPLICA_NUMBER; replica++) {
                    ring.put(hash(instance.address() + "#" + replica), instance);
                }
            }
        }

        /** 顺序无关的集合比对，避免注册中心返回顺序变化时重建整个哈希环。 */
        private boolean matches(List<InstanceInfo> invokers) {
            if (invokers.size() != weights.size()) {
                return false;
            }
            for (InstanceInfo instance : invokers) {
                Double weight = weights.get(instance.address());
                if (weight == null || Double.compare(weight, instance.getWeight()) != 0) {
                    return false;
                }
            }
            return true;
        }

        private InstanceInfo select(String key) {
            if (ring.isEmpty()) {
                return null;
            }
            SortedMap<Long, InstanceInfo> tail = ring.tailMap(hash(key));
            Long node = tail.isEmpty() ? ring.firstKey() : tail.firstKey();
            return ring.get(node);
        }
    }
}
