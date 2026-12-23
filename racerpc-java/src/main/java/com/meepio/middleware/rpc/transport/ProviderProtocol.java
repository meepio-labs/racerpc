package com.meepio.middleware.rpc.transport;

/** Server-side protocol adapter, discovered by name through META-INF/rpc. */
public interface ProviderProtocol {
    Listener createListener();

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
