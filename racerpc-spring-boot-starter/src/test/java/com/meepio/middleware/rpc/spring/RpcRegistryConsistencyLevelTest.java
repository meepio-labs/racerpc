package com.meepio.middleware.rpc.spring;

import com.meepio.middleware.rpc.protocol.ConsistencyLevel;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 校验 {@code rpc.registry.consistencyLevel} 到 Provider 注册选项的解析与映射。
 */
public class RpcRegistryConsistencyLevelTest {

    @Test
    public void defaultsToApEphemeral() {
        RpcProperties.RegistryProps props = new RpcProperties.RegistryProps();
        assertEquals(ConsistencyLevel.AP, props.resolveConsistencyLevel());
        RegisterOptions options = props.newRegisterOptions();
        assertEquals(ConsistencyLevel.AP, options.getConsistencyLevel());
        assertTrue(options.isEphemeral());
    }

    @Test
    public void parsesCpCaseInsensitivelyAndMapsToPersistent() {
        RpcProperties.RegistryProps props = new RpcProperties.RegistryProps();
        props.setConsistencyLevel(" cp ");
        RegisterOptions options = props.newRegisterOptions();
        assertEquals(ConsistencyLevel.CP, options.getConsistencyLevel());
        assertFalse(options.isEphemeral());
    }

    @Test
    public void blankFallsBackToAp() {
        RpcProperties.RegistryProps props = new RpcProperties.RegistryProps();
        props.setConsistencyLevel("   ");
        assertEquals(ConsistencyLevel.AP, props.resolveConsistencyLevel());
    }

    @Test
    public void unsupportedLevelFailsFast() {
        RpcProperties.RegistryProps props = new RpcProperties.RegistryProps();
        props.setConsistencyLevel("LINEARIZABLE");
        try {
            props.resolveConsistencyLevel();
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("LINEARIZABLE"));
        }
    }
}
