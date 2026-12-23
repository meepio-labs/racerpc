package com.meepio.middleware.rpc.registry.nacos;

import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryFactory;

/**
 * Nacos Registry 工厂。
 */
public class NacosRegistryFactory implements RegistryFactory {

    @Override
    public Registry create(RegistryConfig config) {
        return new NacosRegistry(config);
    }

    @Override
    public String type() {
        return "nacos";
    }
}
