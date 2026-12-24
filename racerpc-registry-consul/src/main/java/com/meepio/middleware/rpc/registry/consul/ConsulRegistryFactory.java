package com.meepio.middleware.rpc.registry.consul;

import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryFactory;

/**
 * Consul Registry 工厂。
 */
public class ConsulRegistryFactory implements RegistryFactory {

    @Override
    public Registry create(RegistryConfig config) {
        return new ConsulRegistry(config);
    }

    @Override
    public String type() {
        return "consul";
    }
}
