package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.protocol.InvocationContext;

import java.util.Map;

/**
 * InvocationContext 与协议载体的双向映射 SPI。
 * 自研栈：Frame.attachments；gRPC 栈：metadata headers。
 * conformance 测试必须验证双栈映射一致。
 */
public interface ContextMapper {

    Map<String, String> toAttachments(InvocationContext ctx);

    InvocationContext fromAttachments(Map<String, String> attachments);
}
