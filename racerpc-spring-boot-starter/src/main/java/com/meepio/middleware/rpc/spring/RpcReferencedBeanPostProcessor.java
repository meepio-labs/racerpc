package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.FailfastClusterInvoker;
import com.meepio.middleware.rpc.cluster.FailoverClusterInvoker;
import com.meepio.middleware.rpc.cluster.InvocationOptions;
import com.meepio.middleware.rpc.cluster.LoadBalance;
import com.meepio.middleware.rpc.cluster.LoadBalanceRegistry;
import com.meepio.middleware.rpc.core.ReferFactory;
import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.governance.trace.TracingClusterInvoker;
import com.meepio.middleware.rpc.observation.TraceProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.PropertyValues;
import org.springframework.beans.factory.config.InstantiationAwareBeanPostProcessor;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 为 @RpcReferenced 字段注入 Consumer 动态代理。
 */
public class RpcReferencedBeanPostProcessor implements InstantiationAwareBeanPostProcessor, ApplicationContextAware {

    private static final Logger log = LoggerFactory.getLogger(RpcReferencedBeanPostProcessor.class);

    private ApplicationContext ctx;

    /** 收集被 @RpcReferenced 引用的 serviceKey，供启动预热使用。 */
    private final Set<String> referencedServiceKeys = ConcurrentHashMap.newKeySet();

    public Set<String> getReferencedServiceKeys() { return Collections.unmodifiableSet(referencedServiceKeys); }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.ctx = applicationContext;
    }

    @Override
    public boolean postProcessAfterInstantiation(Object bean, String beanName) {
        return true;
    }

    @Override
    public PropertyValues postProcessProperties(PropertyValues pvs, Object bean, String beanName)
            throws BeansException {
        Class<?> clazz = bean.getClass();
        for (Field field : getAllFields(clazz)) {
            RpcReferenced ref = field.getAnnotation(RpcReferenced.class);
            if (ref == null) {
                continue;
            }
            inject(bean, field, ref);
        }
        return pvs;
    }

    private void inject(Object bean, Field field, RpcReferenced ref) {
        RpcProperties props = ctx.getBean(RpcProperties.class);
        ReferFactory referFactory = ctx.getBean(ReferFactory.class);
        LoadBalanceRegistry loadBalanceRegistry = ctx.getBean(LoadBalanceRegistry.class);

        Class<?> interfaceClass = ref.interfaceClass();
        String serviceKey = ServiceKeyUtil.build(ref.group(), interfaceClass.getName(), ref.version());
        referencedServiceKeys.add(serviceKey);

        InvocationOptions options = InvocationOptions.defaults()
                .setTimeoutMillis(ref.timeoutMillis() > 0 ? ref.timeoutMillis() : props.getGovernance().getTimeoutMillis())
                .setRetries(ref.retries() >= 0 ? ref.retries() : props.getGovernance().getRetry())
                .setCluster(emptyOr(ref.cluster(), props.getGovernance().getCluster()))
                .setLoadBalance(emptyOr(ref.loadBalance(), props.getGovernance().getLoadBalance()));

        LoadBalance loadBalance = loadBalanceRegistry.resolve(options.getLoadBalance());
        ClusterInvoker clusterInvoker = buildClusterInvoker(options.getCluster(), loadBalance);
        TraceProvider traceProvider = ctx.getBeanProvider(TraceProvider.class).getIfAvailable();
        if (traceProvider != null) {
            clusterInvoker = new TracingClusterInvoker(clusterInvoker, traceProvider);
        }

        Object proxy = referFactory.create(interfaceClass, serviceKey, options, loadBalance, clusterInvoker);
        field.setAccessible(true);
        try {
            field.set(bean, proxy);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("inject @RpcReferenced failed: " + field.getName(), e);
        }
        log.info("@RpcReferenced injected: {} (loadBalance={}, cluster={})",
                serviceKey, loadBalance.type(), clusterInvoker.type());
    }

    private ClusterInvoker buildClusterInvoker(String cluster, LoadBalance lb) {
        if ("failover".equalsIgnoreCase(cluster)) {
            return new FailoverClusterInvoker(lb);
        }
        return new FailfastClusterInvoker(lb);
    }

    private String emptyOr(String v, String fallback) {
        return (v == null || v.isEmpty()) ? fallback : v;
    }

    private java.util.List<Field> getAllFields(Class<?> clazz) {
        java.util.List<Field> fields = new java.util.ArrayList<Field>();
        while (clazz != null && clazz != Object.class) {
            for (Field f : clazz.getDeclaredFields()) {
                fields.add(f);
            }
            clazz = clazz.getSuperclass();
        }
        return fields;
    }
}
