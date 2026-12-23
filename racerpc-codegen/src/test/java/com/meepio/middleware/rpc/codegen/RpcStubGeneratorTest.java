package com.meepio.middleware.rpc.codegen;

import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import org.junit.Test;

import java.util.Arrays;

import static org.junit.Assert.assertTrue;

/**
 * RpcStubGenerator 单测：从 proto service 描述生成框架 Stub/Skeleton，断言关键片段。
 */
public class RpcStubGeneratorTest {

    @Test
    public void testGenerateHelloServiceStubs() {
        RpcStubGenerator gen = new RpcStubGenerator("com.meepio.demo.api", "Hello", "HelloProto");
        ServiceDescriptorProto service = RpcStubGenerator.buildServiceProto("HelloService", Arrays.asList(
                new RpcStubGenerator.MethodSig("SayHello", ".com.meepio.demo.api.HelloReq",
                        ".com.meepio.demo.api.HelloResp")
        ));

        String src = gen.generate(service);

        // 包声明
        assertTrue("package decl", src.contains("package com.meepio.demo.api;"));
        // 服务接口 + 方法签名（SayHello → sayHello）
        assertTrue("interface", src.contains("public interface HelloService {"));
        assertTrue("method sayHello", src.contains("HelloProto.HelloResp sayHello(HelloProto.HelloReq request);"));
        // Provider 基类
        assertTrue("provider base", src.contains("public abstract class HelloProviderBase implements HelloService {"));
        assertTrue("export", src.contains("server.export(serviceKey, HelloService.class, this);"));
        // Consumer Stub
        assertTrue("stub", src.contains("public final class HelloStub {"));
        assertTrue("stub create", src.contains("ReferFactory factory = new ReferFactory(discovery, client);"));
        // serviceKey 拼装
        assertTrue("serviceKey build", src.contains("ServiceKeyUtil.build(group,"));
    }
}
