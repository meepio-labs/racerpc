package com.meepio.middleware.rpc.registry;

import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;

public class StaticRegistryTest {

    private static final String SERVICE_KEY = "default/com.example.OrderService:1.0.0";

    @Test
    public void unsubscribeRemovesOnlyGivenListener() {
        StaticRegistry registry = new StaticRegistry();
        AtomicInteger firstEvents = new AtomicInteger();
        AtomicInteger secondEvents = new AtomicInteger();
        NotifyListener first = (key, instances) -> firstEvents.incrementAndGet();
        NotifyListener second = (key, instances) -> secondEvents.incrementAndGet();

        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), first);
        registry.subscribe(SERVICE_KEY, SubscribeOptions.defaultInstance(), second);
        registry.register(instance(19031), RegisterOptions.defaultInstance());
        assertEquals(1, firstEvents.get());
        assertEquals(1, secondEvents.get());

        registry.unsubscribe(SERVICE_KEY, first);
        registry.register(instance(19032), RegisterOptions.defaultInstance());
        assertEquals(1, firstEvents.get());
        assertEquals(2, secondEvents.get());

        registry.unsubscribe(SERVICE_KEY, second);
        registry.register(instance(19033), RegisterOptions.defaultInstance());
        assertEquals(1, firstEvents.get());
        assertEquals(2, secondEvents.get());
    }

    private static InstanceInfo instance(int port) {
        return new InstanceInfo()
                .setServiceKey(SERVICE_KEY)
                .setHost("127.0.0.1")
                .setPort(port);
    }
}
