package com.meepio.middleware.rpc.config.nacos;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
import com.meepio.middleware.rpc.config.ConfigCenter;
import com.meepio.middleware.rpc.config.ConfigCenterConfig;
import com.meepio.middleware.rpc.config.ConfigListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;

/**
 * Nacos ConfigCenter 适配。独立 ConfigService 实例，与 NacosRegistry 的 NamingService 解耦。
 * 即便同用 Nacos，也连不同集群地址、独立连接池。
 */
public class NacosConfigCenter implements ConfigCenter {

    private static final Logger log = LoggerFactory.getLogger(NacosConfigCenter.class);

    private final ConfigService configService;
    private final ConcurrentMap<String, Listener> listeners = new ConcurrentHashMap<String, Listener>();

    public NacosConfigCenter(ConfigCenterConfig config) {
        Properties props = buildProps(config);
        try {
            this.configService = NacosFactory.createConfigService(props);
            log.info("nacos config center connected: {}", config.getAddress());
        } catch (NacosException e) {
            throw new RuntimeException("init nacos configService failed: " + config.getAddress(), e);
        }
    }

    @Override
    public String getConfig(String dataId, String group) {
        try {
            return configService.getConfig(dataId, group == null ? "DEFAULT_GROUP" : group, 3000L);
        } catch (NacosException e) {
            log.warn("nacos getConfig failed: {}/{}", dataId, group, e);
            return null;
        }
    }

    @Override
    public void subscribe(final String dataId, final String group, final ConfigListener listener) {
        String grp = group == null ? "DEFAULT_GROUP" : group;
        Listener nacosListener = new Listener() {
            @Override
            public Executor getExecutor() {
                return null; // 用默认线程池
            }
            @Override
            public void receiveConfigInfo(String configInfo) {
                listener.onChange(dataId, grp, configInfo);
            }
        };
        try {
            configService.addListener(dataId, grp, nacosListener);
            listeners.put(key(dataId, grp), nacosListener);
        } catch (NacosException e) {
            log.warn("nacos subscribe failed: {}/{}", dataId, grp, e);
        }
    }

    @Override
    public void publish(String dataId, String group, String content) {
        String grp = group == null ? "DEFAULT_GROUP" : group;
        try {
            configService.publishConfig(dataId, grp, content);
        } catch (NacosException e) {
            throw new RuntimeException("nacos publish failed: " + dataId + "/" + grp, e);
        }
    }

    @Override
    public void close() {
        try {
            configService.shutDown();
        } catch (NacosException e) {
            log.warn("nacos configService shutDown failed", e);
        }
        listeners.clear();
    }

    private Properties buildProps(ConfigCenterConfig config) {
        Properties props = new Properties();
        props.setProperty("serverAddr", config.getAddress());
        if (config.getNamespace() != null) {
            props.setProperty("namespace", config.getNamespace());
        }
        if (config.getExtra() != null) {
            for (Map.Entry<String, String> e : config.getExtra().entrySet()) {
                props.setProperty(e.getKey(), e.getValue());
            }
        }
        return props;
    }

    private String key(String dataId, String group) {
        return dataId + "@" + group;
    }
}
