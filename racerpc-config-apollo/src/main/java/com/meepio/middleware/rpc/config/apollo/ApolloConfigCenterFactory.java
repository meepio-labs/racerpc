package com.meepio.middleware.rpc.config.apollo;

import com.meepio.middleware.rpc.config.ConfigCenter;
import com.meepio.middleware.rpc.config.ConfigCenterConfig;
import com.meepio.middleware.rpc.config.ConfigCenterFactory;

/**
 * Apollo ConfigCenter 工厂。
 */
public class ApolloConfigCenterFactory implements ConfigCenterFactory {

    @Override
    public ConfigCenter create(ConfigCenterConfig config) {
        return new ApolloConfigCenter(config);
    }

    @Override
    public String type() {
        return "apollo";
    }
}
