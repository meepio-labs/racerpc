package com.meepio.middleware.rpc.config;

import java.util.Map;

/**
 * ConfigCenter 配置。
 */
public class ConfigCenterConfig {

    private String type;        // nacos | apollo | etcd | custom
    private String address;
    private String namespace;
    private Map<String, String> extra;

    public String getType() { return type; }
    public ConfigCenterConfig setType(String type) { this.type = type; return this; }

    public String getAddress() { return address; }
    public ConfigCenterConfig setAddress(String address) { this.address = address; return this; }

    public String getNamespace() { return namespace; }
    public ConfigCenterConfig setNamespace(String namespace) { this.namespace = namespace; return this; }

    public Map<String, String> getExtra() { return extra; }
    public ConfigCenterConfig setExtra(Map<String, String> extra) { this.extra = extra; return this; }
}
