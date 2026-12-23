package com.meepio.middleware.rpc.registry;

/**
 * Registry SPI 工厂。
 */
public interface RegistryFactory {

    Registry create(RegistryConfig config);

    String type();   // nacos | zk | etcd | consul
}
