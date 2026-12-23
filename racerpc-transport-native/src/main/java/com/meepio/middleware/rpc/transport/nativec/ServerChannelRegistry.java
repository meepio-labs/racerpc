package com.meepio.middleware.rpc.transport.nativec;

import io.netty.channel.Channel;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/** @deprecated Native responses carry their originating channel on the local frame. */
@Deprecated
public final class ServerChannelRegistry {

    private static final ConcurrentMap<Long, Channel> REQUEST_CHANNEL = new ConcurrentHashMap<Long, Channel>();

    private ServerChannelRegistry() {
    }

    public static void register(long requestId, Channel channel) {
        REQUEST_CHANNEL.put(requestId, channel);
    }

    public static Channel get(long requestId) {
        return REQUEST_CHANNEL.get(requestId);
    }

    public static void remove(long requestId) {
        REQUEST_CHANNEL.remove(requestId);
    }

    /** channel 关闭时清理所有该 channel 关联的 requestId */
    public static void removeChannel(Channel channel) {
        REQUEST_CHANNEL.entrySet().removeIf(e -> e.getValue() == channel);
    }
}
