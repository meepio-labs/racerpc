package com.meepio.middleware.rpc.registry.weaver;

import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.RegistryConfig;
import com.meepio.middleware.rpc.registry.RegistryFactory;

/**
 * Weaver 注册中心适配工厂。
 *
 * <p>通过 RaceRPC {@code ExtensionLoader} 从
 * {@code META-INF/rpc/com.meepio.middleware.rpc.registry.RegistryFactory} 加载，
 * 配置 {@code rpc.registry.type=weaver} 后生效。</p>
 *
 * <p>配置约定：</p>
 * <ul>
 *   <li>{@code rpc.registry.address}：Weaver Server gRPC 地址列表（逗号分隔，如 {@code 127.0.0.1:9090}）；</li>
 *   <li>{@code rpc.registry.namespace}：Weaver namespace，缺省 {@code default}；</li>
 *   <li>{@code rpc.registry.extra.cluster}：Weaver cluster，缺省 {@code default}；</li>
 *   <li>{@code rpc.registry.extra.clientId}：Weaver 客户端标识，缺省 {@code racerpc-registry-weaver}；</li>
 *   <li>{@code rpc.registry.extra.rpcTimeoutMs}：单次 RPC 超时毫秒，缺省 5000。</li>
 * </ul>
 */
public class WeaverRegistryFactory implements RegistryFactory {

    /** 返回适配器类型名，与 rpc.registry.type 配置值一致。 */
    @Override
    public Registry create(RegistryConfig config) {
        return new WeaverRegistry(config);
    }

    /** @return 适配器类型名 {@code weaver} */
    @Override
    public String type() {
        return "weaver";
    }
}
