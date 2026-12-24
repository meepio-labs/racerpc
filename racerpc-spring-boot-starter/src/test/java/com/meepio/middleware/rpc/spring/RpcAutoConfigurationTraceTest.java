package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.observation.NoopTraceProvider;
import com.meepio.middleware.rpc.observation.SkyWalkingTraceProvider;
import com.meepio.middleware.rpc.observation.TraceProvider;
import org.junit.Test;

import java.lang.reflect.Field;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 校验 {@code rpc.trace.type} 到 TraceProvider 的装配映射。
 * <p>
 * 直接调用工厂方法，不启动 Spring 上下文，避免测试拉起 Netty 端口。
 */
public class RpcAutoConfigurationTraceTest {

    @Test
    public void defaultTypeRegistersNoop() throws Exception {
        TraceProvider provider = providerFor(new RpcProperties());

        assertTrue(provider instanceof NoopTraceProvider);
        assertEquals("noop", provider.type());
    }

    @Test
    public void skywalkingTypeRegistersAdapter() throws Exception {
        RpcProperties props = new RpcProperties();
        props.getTrace().setType("SkyWalking");

        TraceProvider provider = providerFor(props);

        assertTrue(provider instanceof SkyWalkingTraceProvider);
    }

    @Test
    public void blankTypeFallsBackToNoop() throws Exception {
        RpcProperties props = new RpcProperties();
        props.getTrace().setType("  ");

        TraceProvider provider = providerFor(props);

        assertTrue(provider instanceof NoopTraceProvider);
    }

    @Test
    public void unsupportedTypeFailsFast() throws Exception {
        RpcProperties props = new RpcProperties();
        props.getTrace().setType("zipkin");
        RpcAutoConfiguration configuration = new RpcAutoConfiguration();
        injectProps(configuration, props);

        try {
            configuration.rpcTraceProvider();
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("zipkin"));
            return;
        }
        throw new AssertionError("unsupported rpc.trace.type should fail fast");
    }

    private static TraceProvider providerFor(RpcProperties props) throws Exception {
        RpcAutoConfiguration configuration = new RpcAutoConfiguration();
        injectProps(configuration, props);
        return configuration.rpcTraceProvider();
    }

    private static void injectProps(RpcAutoConfiguration configuration, RpcProperties props) throws Exception {
        Field field = RpcAutoConfiguration.class.getDeclaredField("props");
        field.setAccessible(true);
        field.set(configuration, props);
    }
}
