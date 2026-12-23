package com.meepio.middleware.rpc.config.apollo;

import com.ctrip.framework.apollo.Config;
import com.ctrip.framework.apollo.ConfigChangeListener;
import com.ctrip.framework.apollo.ConfigService;
import com.ctrip.framework.apollo.model.ConfigChangeEvent;
import com.meepio.middleware.rpc.config.ConfigCenter;
import com.meepio.middleware.rpc.config.ConfigCenterConfig;
import com.meepio.middleware.rpc.config.ConfigListener;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Apollo ConfigCenter 适配。
 * Apollo 适合治理规则下发：灰度发布、版本回滚、权限管控成熟。
 */
public class ApolloConfigCenter implements ConfigCenter {

    private final ConfigCenterConfig config;
    /** dataId@group -> ConfigListener，便于 close 时反注册 */
    private final ConcurrentMap<String, ConfigChangeListener> listeners
            = new ConcurrentHashMap<String, ConfigChangeListener>();

    public ApolloConfigCenter(ConfigCenterConfig config) {
        this.config = config;
        // Apollo 通过系统属性/AppId 初始化，ConfigService.loadConfig 延迟到首次 getConfig
        if (config.getAddress() != null) {
            System.setProperty("apollo.meta", config.getAddress());
        }
        if (config.getNamespace() != null) {
            System.setProperty("apollo.bootstrap.namespaces", config.getNamespace());
        }
    }

    @Override
    public String getConfig(String dataId, String group) {
        // Apollo 的 namespace 概念近似 group；dataId 作为 key
        Config cfg = ConfigService.getConfig(group == null ? "application" : group);
        return cfg.getProperty(dataId, null);
    }

    @Override
    public void subscribe(String dataId, String group, final ConfigListener listener) {
        final Config cfg = ConfigService.getConfig(group == null ? "application" : group);
        ConfigChangeListener apolloListener = new ConfigChangeListener() {
            @Override
            public void onChange(ConfigChangeEvent changeEvent) {
                if (changeEvent.changedKeys().contains(dataId)) {
                    String newContent = changeEvent.getChange(dataId).getNewValue();
                    listener.onChange(dataId, group, newContent);
                }
            }
        };
        cfg.addChangeListener(apolloListener);
        listeners.put(key(dataId, group), apolloListener);
    }

    @Override
    public void publish(String dataId, String group, String content) {
        // Apollo 客户端无写接口，发布通过 Apollo Portal/开放 API。此处记录待发布内容。
        throw new UnsupportedOperationException(
                "Apollo publish via client not supported, use Apollo Portal or Open API");
    }

    @Override
    public void close() {
        listeners.clear();
    }

    private String key(String dataId, String group) {
        return dataId + "@" + group;
    }
}
