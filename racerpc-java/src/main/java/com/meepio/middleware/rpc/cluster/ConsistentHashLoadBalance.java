package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.nio.charset.Charset;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 一致性哈希负载均衡：同一组参数固定落到同一实例，适合缓存、分片这类有状态调用。
 * <p>
 * 每个实例在环上占 160 个虚拟节点，哈希算法为 MD5，与 JVM 版本无关，可跨进程稳定复现。
 * 参数按 {@code toString()} 参与哈希，自定义类型需要提供稳定实现；实例权重不参与哈希分布。
 */
public class ConsistentHashLoadBalance implements LoadBalance {

    private static final int REPLICA_NUMBER = 160;
    private static final String HASH_ALGORITHM = "MD5";
    private static final Charset UTF_8 = Charset.forName("UTF-8");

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
        int identity = identityOf(invokers);
        Selector selector = selectors.get(methodKey);
        if (selector == null || selector.identity != identity) {
            selector = new Selector(invokers, identity);
            selectors.put(methodKey, selector);
        }
        return selector.select(buildKey(invocation));
    }

    @Override
    public String type() {
        return "consistenthash";
    }

    /** 实例集合不变时复用哈希环；address+weight 的哈希作为环版本号。 */
    private static int identityOf(List<InstanceInfo> invokers) {
        int identity = 1;
        for (InstanceInfo instance : invokers) {
            identity = 31 * identity + instance.address().hashCode();
            identity = 31 * identity + instance.getWeight();
        }
        return identity;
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
                key.append(',').append(String.valueOf(arg));
            }
        }
        return key.toString();
    }

    private static long hash(String key) {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance(HASH_ALGORITHM);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("hash algorithm unavailable: " + HASH_ALGORITHM, e);
        }
        byte[] bytes = digest.digest(key.getBytes(UTF_8));
        return ((long) (bytes[3] & 0xFF) << 24)
                | ((long) (bytes[2] & 0xFF) << 16)
                | ((long) (bytes[1] & 0xFF) << 8)
                | (bytes[0] & 0xFF);
    }

    private static final class Selector {

        private final int identity;
        private final TreeMap<Long, InstanceInfo> ring = new TreeMap<Long, InstanceInfo>();

        private Selector(List<InstanceInfo> invokers, int identity) {
            this.identity = identity;
            for (InstanceInfo instance : invokers) {
                for (int replica = 0; replica < REPLICA_NUMBER; replica++) {
                    ring.put(hash(instance.address() + "#" + replica), instance);
                }
            }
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
