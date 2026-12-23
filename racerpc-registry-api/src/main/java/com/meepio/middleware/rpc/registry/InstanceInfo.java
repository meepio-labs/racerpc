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
    private int weight = 1;
    private Map<String, String> metadata;

    public String getServiceKey() { return serviceKey; }
    public InstanceInfo setServiceKey(String serviceKey) { this.serviceKey = serviceKey; return this; }

    public String getHost() { return host; }
    public InstanceInfo setHost(String host) { this.host = host; return this; }

    public int getPort() { return port; }
    public InstanceInfo setPort(int port) { this.port = port; return this; }

    public String getTransportType() { return transportType; }
    public InstanceInfo setTransportType(String transportType) { this.transportType = transportType; return this; }

    public int getWeight() { return weight; }
    public InstanceInfo setWeight(int weight) { this.weight = weight; return this; }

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
