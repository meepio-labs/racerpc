package com.meepio.middleware.rpc.codegen;

import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileOptions;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorRequest;
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorResponse;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * RpcProtocPlugin 端到端：构造 CodeGeneratorRequest（含 service），验证生成文件名与内容。
 * 模拟 protoc 把解析结果交给插件的过程，不依赖外部 protoc 可执行文件。
 */
public class RpcProtocPluginTest {

    @Test
    public void testGenerateStubFromRequest() {
        FileDescriptorProto file = FileDescriptorProto.newBuilder()
                .setName("hello.proto")
                .setPackage("demo")
                .setOptions(FileOptions.newBuilder()
                        .setJavaPackage("com.meepio.demo.api")
                        .setJavaOuterClassname("HelloProto")
                        .build())
                .addService(ServiceDescriptorProto.newBuilder()
                        .setName("HelloService")
                        .addMethod(MethodDescriptorProto.newBuilder()
                                .setName("SayHello")
                                .setInputType(".demo.HelloReq")
                                .setOutputType(".demo.HelloResp")
                                .build())
                        .build())
                .build();

        CodeGeneratorRequest request = CodeGeneratorRequest.newBuilder()
                .addProtoFile(file)
                .addFileToGenerate("hello.proto")
                .build();

        CodeGeneratorResponse response = RpcProtocPlugin.generate(request);
        assertEquals(1, response.getFileCount());

        CodeGeneratorResponse.File gen = response.getFile(0);
        // java_package=com.meepio.demo.api → com/meepio/demo/api/HelloStubs.java
        assertEquals("com/meepio/demo/api/HelloStubs.java", gen.getName());
        assertTrue("package decl", gen.getContent().contains("package com.meepio.demo.api;"));
        assertTrue("interface", gen.getContent().contains("public interface HelloService {"));
        assertTrue("method", gen.getContent().contains("HelloProto.HelloResp sayHello(HelloProto.HelloReq request);"));
        assertTrue("provider base", gen.getContent().contains("public abstract class HelloProviderBase implements HelloService {"));
        assertTrue("stub", gen.getContent().contains("public final class HelloStub {"));
    }
}
