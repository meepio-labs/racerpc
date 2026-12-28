package com.meepio.middleware.rpc.registry;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;

import java.util.Map;

/**
 * 注册实例信息。
 */
public class InstanceInfo {

    private String serviceKey;        // group/interface:version
    private String host;
    private int port;
    private String transportType;     // native | grpc
    /** 实例所属集群（Weaver 实例属性，用于机房/泳道分组；不参与服务键隔离）。 */
    private String cluster;
    /** 实例权重，默认 1。Nacos 等注册中心允许小数权重。 */
    private double weight = 1.0d;
    private Map<String, String> metadata;

    public String getServiceKey() { return serviceKey; }
    public InstanceInfo setServiceKey(String serviceKey) { this.serviceKey = serviceKey; return this; }

    public String getHost() { return host; }
    public InstanceInfo setHost(String host) { this.host = host; return this; }

    public int getPort() { return port; }
    public InstanceInfo setPort(int port) { this.port = port; return this; }

    public String getTransportType() { return transportType; }
    public InstanceInfo setTransportType(String transportType) { this.transportType = transportType; return this; }

    public String getCluster() { return cluster; }
    public InstanceInfo setCluster(String cluster) { this.cluster = cluster; return this; }

    public double getWeight() { return weight; }
    public InstanceInfo setWeight(double weight) { this.weight = weight; return this; }

    public Map<String, String> getMetadata() { return metadata; }
    public InstanceInfo setMetadata(Map<String, String> metadata) { this.metadata = metadata; return this; }

    /** 唯一标识 host:port */
    public String address() {
        return host + ":" + port;
    }

    @Override
    public String toString() {
        return "Instance{" + serviceKey + "@" + address() + ", w=" + weight + ", t=" + transportType + "}";
    }
}
