package com.meepio.middleware.rpc.codegen;

import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;

import java.util.List;

/**
 * Protobuf IDL → 框架 Stub/Skeleton 代码生成器。
 * <p>
 * 输入：protoc 解析出的 {@link ServiceDescriptorProto}（service 定义 + 方法 + 方法选项）。
 * 输出：Java 源码字符串，包含：
 *   <ul>
 *     <li>服务接口 {@code <Name>Service}（业务实现此接口）</li>
 *     <li>Provider 基类 {@code <Name>ProviderBase}：把接口方法注册到 RpcServer</li>
 *     <li>Consumer Stub {@code <Name>Stub}：用 RpcClient + ClusterInvoker 生成代理</li>
 *   </ul>
 * <p>
 * 设计取舍：本生成器只产出框架接入胶水代码，不重复生成 protobuf 消息类（消息类由
 * 标准 protoc --java_out 生成，避免与官方 codegen 冲突）。生成的方法签名以
 * protobuf 消息类作为入参/返回值。
 * <p>
 * IDL 约定（proto3）：
 * <pre>
 *   syntax = "proto3";
 *   package demo;
 *   option java_package = "com.meepio.demo.api";
 *   option java_outer_classname = "HelloProto";
 *   service HelloService {
 *     rpc SayHello (HelloReq) returns (HelloResp);
 *   }
 * </pre>
 * 生成器把 SayHello 转为 Java sayHello(HelloReq) → HelloResp。
 */
public class RpcStubGenerator {

    private final String javaPackage;
    private final String serviceName;
    private final String protoOuterClass;   // java_outer_classname，消息类内嵌其中

    public RpcStubGenerator(String javaPackage, String serviceName, String protoOuterClass) {
        this.javaPackage = javaPackage;
        this.serviceName = serviceName;
        this.protoOuterClass = protoOuterClass;
    }

    /** 生成完整 Java 源码 */
    public String generate(ServiceDescriptorProto service) {
        StringBuilder sb = new StringBuilder();
        sb.append("package ").append(javaPackage).append(";\n\n");
        sb.append("import com.meepio.middleware.rpc.cluster.ClusterInvoker;\n");
        sb.append("import com.meepio.middleware.rpc.cluster.InvocationOptions;\n");
        sb.append("import com.meepio.middleware.rpc.cluster.LoadBalance;\n");
        sb.append("import com.meepio.middleware.rpc.core.ReferFactory;\n");
        sb.append("import com.meepio.middleware.rpc.core.RegistryDiscovery;\n");
        sb.append("import com.meepio.middleware.rpc.core.RpcClient;\n");
        sb.append("import com.meepio.middleware.rpc.core.RpcServer;\n");
        sb.append("import com.meepio.middleware.rpc.core.ServiceKeyUtil;\n");
        sb.append("import ").append(javaPackage).append(".").append(protoOuterClass).append(";\n\n");

        // 1) 服务接口
        appendServiceInterface(sb, service);

        // 2) Provider 基类
        appendProviderBase(sb, service);

        // 3) Consumer Stub
        appendStub(sb, service);

        return sb.toString();
    }

    private void appendServiceInterface(StringBuilder sb, ServiceDescriptorProto service) {
        sb.append("/** Auto-generated service interface. */\n");
        sb.append("public interface ").append(serviceName).append("Service {\n");
        for (MethodDescriptorProto m : service.getMethodList()) {
            String javaName = lowerFirst(m.getName());
            // protobuf FQ type 形如 ".com.meepio.demo.api.HelloReq"；取 simple name 后拼 outer 类前缀
            String inType = protoOuterClass + "." + simpleName(m.getInputType());
            String outType = protoOuterClass + "." + simpleName(m.getOutputType());
            sb.append("    ").append(outType).append(" ")
                    .append(javaName).append("(").append(inType).append(" request);\n");
        }
        sb.append("}\n\n");
    }

    private void appendProviderBase(StringBuilder sb, ServiceDescriptorProto service) {
        sb.append("/** Auto-generated provider base: binds interface methods to RpcServer. */\n");
        sb.append("public abstract class ").append(serviceName).append("ProviderBase implements ")
                .append(serviceName).append("Service {\n");
        sb.append("    public void export(RpcServer server, String group, String version) {\n");
        sb.append("        String serviceKey = ServiceKeyUtil.build(group, \"")
                .append(javaPackage).append(".").append(serviceName).append("Service\", version);\n");
        sb.append("        server.export(serviceKey, ").append(serviceName).append("Service.class, this);\n");
        sb.append("    }\n");
        sb.append("}\n\n");
    }

    private void appendStub(StringBuilder sb, ServiceDescriptorProto service) {
        sb.append("/** Auto-generated consumer stub. */\n");
        sb.append("public final class ").append(serviceName).append("Stub {\n");
        sb.append("    public static ").append(serviceName).append("Service create(\n");
        sb.append("            RegistryDiscovery discovery, RpcClient client,\n");
        sb.append("            LoadBalance lb, ClusterInvoker cluster, InvocationOptions options,\n");
        sb.append("            String group, String version) {\n");
        sb.append("        String serviceKey = ServiceKeyUtil.build(group, \"")
                .append(javaPackage).append(".").append(serviceName).append("Service\", version);\n");
        sb.append("        ReferFactory factory = new ReferFactory(discovery, client);\n");
        sb.append("        return factory.create(").append(serviceName).append("Service.class, serviceKey, options, lb, cluster);\n");
        sb.append("    }\n");
        sb.append("}\n");
    }

    /** ".com.meepio.demo.api.HelloReq" → "HelloReq"（去包前缀与起始点） */
    private String simpleName(String fqType) {
        if (fqType == null) return "";
        String t = fqType.startsWith(".") ? fqType.substring(1) : fqType;
        int idx = t.lastIndexOf(".");
        return idx >= 0 ? t.substring(idx + 1) : t;
    }

    private String lowerFirst(String s) {
        if (s == null || s.isEmpty()) return s;
        return Character.toLowerCase(s.charAt(0)) + s.substring(1);
    }

    /** 便捷构造：从 service 名 + 方法列表构造 ServiceDescriptorProto（供测试用） */
    public static ServiceDescriptorProto buildServiceProto(String name, List<MethodSig> methods) {
        ServiceDescriptorProto.Builder b = ServiceDescriptorProto.newBuilder().setName(name);
        for (MethodSig m : methods) {
            b.addMethod(MethodDescriptorProto.newBuilder()
                    .setName(m.name)
                    .setInputType(m.inputType)
                    .setOutputType(m.outputType)
                    .build());
        }
        return b.build();
    }

    public static class MethodSig {
        public final String name;
        public final String inputType;
        public final String outputType;
        public MethodSig(String name, String inputType, String outputType) {
            this.name = name;
            this.inputType = inputType;
            this.outputType = outputType;
        }
    }
}
