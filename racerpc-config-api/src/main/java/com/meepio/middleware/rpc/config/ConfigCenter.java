package com.meepio.middleware.rpc.config;

/**
 * 配置中心 SPI。与 Registry 完全独立：独立配置项、独立 client、独立部署。
 */
public interface ConfigCenter {

    String getConfig(String dataId, String group);

    void subscribe(String dataId, String group, ConfigListener listener);

    void publish(String dataId, String group, String content);

    void close();
}
