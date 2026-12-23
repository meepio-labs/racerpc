package com.meepio.middleware.rpc.example;

import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.spring.RpcAutoConfiguration;
import org.junit.Test;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.Collections;

import static org.junit.Assert.*;

public class RegistryStarterTest {
    @Test
    public void defaultsToStatic() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext(RpcAutoConfiguration.class)) {
            assertTrue(ctx.getBean(Registry.class) instanceof StaticRegistry);
        }
    }

    @Test
    public void missingAdapterFailsStartup() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            selectRegistry(ctx, "missing");
            BeanCreationException failure = assertThrows(BeanCreationException.class, ctx::refresh);
            assertTrue(failure.getMostSpecificCause().getMessage().contains("rpc.registry.type=missing"));
        }
    }

    @Test
    public void explicitRegistryBeanTakesPrecedence() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            Registry custom = new StaticRegistry();
            ctx.registerBean("customRegistry", Registry.class, () -> custom);
            selectRegistry(ctx, "missing");
            ctx.refresh();
            assertSame(custom, ctx.getBean(Registry.class));
        }
    }

    private void selectRegistry(AnnotationConfigApplicationContext ctx, String type) {
        ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("registryTest",
                Collections.singletonMap("rpc.registry.type", type)));
        ctx.register(RpcAutoConfiguration.class);
    }
}
