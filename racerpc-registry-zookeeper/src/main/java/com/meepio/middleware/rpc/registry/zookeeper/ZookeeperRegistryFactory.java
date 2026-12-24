package com.meepio.middleware.rpc.registry.zookeeper;

import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryFactory;

/**
 * ZooKeeper Registry 工厂。
 */
public class ZookeeperRegistryFactory implements RegistryFactory {

    @Override
    public Registry create(RegistryConfig config) {
        return new ZookeeperRegistry(config);
    }

    @Override
    public String type() {
        return "zookeeper";
    }
}
