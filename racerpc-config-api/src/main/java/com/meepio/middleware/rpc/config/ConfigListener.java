package com.meepio.middleware.rpc.config;

/**
 * 配置变更监听器。
 */
public interface ConfigListener {
    void onChange(String dataId, String group, String newContent);
}
