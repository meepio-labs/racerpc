package com.meepio.middleware.rpc.registry;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;

/**
 * 注册选项。
 */
public class RegisterOptions {

    private ConsistencyLevel consistencyLevel = ConsistencyLevel.AP;
    private boolean ephemeral = true;

    public ConsistencyLevel getConsistencyLevel() { return consistencyLevel; }
    public RegisterOptions setConsistencyLevel(ConsistencyLevel level) { this.consistencyLevel = level; return this; }

    public boolean isEphemeral() { return ephemeral; }
    public RegisterOptions setEphemeral(boolean ephemeral) { this.ephemeral = ephemeral; return this; }

    public static RegisterOptions defaultInstance() {
        return new RegisterOptions();
    }
}
