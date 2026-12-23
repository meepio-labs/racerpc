package com.meepio.middleware.rpc.cluster;

import com.meepio.middleware.rpc.registry.InstanceInfo;

import java.util.List;

/**
 * 路由 SPI。路由链：灰度/分组/同机房路由在前，负载均衡在后。
 */
public interface Router {

    List<InstanceInfo> route(List<InstanceInfo> invokers, Invocation invocation);

    int order();
}
