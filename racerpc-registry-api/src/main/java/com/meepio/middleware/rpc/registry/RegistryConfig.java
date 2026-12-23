package com.meepio.middleware.rpc.registry;

/**
 * Registry 配置。
 */
public class RegistryConfig {

    private String type;          // nacos | zk | etcd | consul
    private String address;       // 注册中心地址
    private String namespace;
    private String username;
    private String password;
    private java.util.Map<String, String> extra;

    public String getType() { return type; }
    public RegistryConfig setType(String type) { this.type = type; return this; }

    public String getAddress() { return address; }
    public RegistryConfig setAddress(String address) { this.address = address; return this; }

    public String getNamespace() { return namespace; }
    public RegistryConfig setNamespace(String namespace) { this.namespace = namespace; return this; }

    public String getUsername() { return username; }
    public RegistryConfig setUsername(String username) { this.username = username; return this; }

    public String getPassword() { return password; }
    public RegistryConfig setPassword(String password) { this.password = password; return this; }

    public java.util.Map<String, String> getExtra() { return extra; }
    public RegistryConfig setExtra(java.util.Map<String, String> extra) { this.extra = extra; return this; }
}
