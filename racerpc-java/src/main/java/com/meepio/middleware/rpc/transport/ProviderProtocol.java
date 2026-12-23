package com.meepio.middleware.rpc.transport;

/** Server-side protocol adapter, discovered by name through META-INF/rpc. */
public interface ProviderProtocol {
    Listener createListener();

    /**
     * 按 TLS 配置创建监听器。协议不支持 TLS 时直接拒绝，避免静默降级成明文。
     */
    default Listener createListener(TlsSettings tls) {
        if (tls != null && tls.isEnabled()) {
            throw new IllegalArgumentException("Provider protocol " + getClass().getSimpleName()
                    + " does not support TLS");
        }
        return createListener();
    }

    interface Listener extends TransportServer {
        /** Bind the protocol contract to an exported service. Return false if it has no such contract. */
        boolean export(String serviceKey, Class<?> api, Object implementation);

        /** Optional per-service contract from the provider configuration. */
        default boolean export(String serviceKey, Class<?> api, Object implementation,
                               java.util.Map<String, String> contract) {
            if (!contract.isEmpty()) {
                throw new IllegalArgumentException("This listener does not accept contract options for " + serviceKey);
            }
            return export(serviceKey, api, implementation);
        }
    }
}
