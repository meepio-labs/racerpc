package com.meepio.middleware.rpc.config.nacos;

import com.meepio.middleware.rpc.config.ConfigCenter;
import com.meepio.middleware.rpc.config.ConfigCenterConfig;
import com.meepio.middleware.rpc.config.ConfigCenterFactory;

/**
 * Nacos ConfigCenter 工厂。与 NacosRegistryFactory 独立，各自创建 client。
 */
public class NacosConfigCenterFactory implements ConfigCenterFactory {

    @Override
    public ConfigCenter create(ConfigCenterConfig config) {
        return new NacosConfigCenter(config);
    }

    @Override
    public String type() {
        return "nacos";
    }
}
