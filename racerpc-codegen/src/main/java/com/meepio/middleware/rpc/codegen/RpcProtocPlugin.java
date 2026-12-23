package com.meepio.middleware.rpc.codegen;

import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorRequest;
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorResponse;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * protoc codegen plugin 入口。
 * <p>
 * 实现标准 protoc 插件协议：
 * <ol>
 *   <li>从 stdin 读取 {@link CodeGeneratorRequest}（protoc 序列化好的所有 .proto 文件描述）；</li>
 *   <li>对每个 service 调用 {@link RpcStubGenerator} 生成 Java 源码；</li>
 *   <li>把生成文件塞进 {@link CodeGeneratorResponse}，序列化后写到 stdout。</li>
 * </ol>
 * protoc 通过 {@code --<plugin>_out=<dir>} 调用本插件，生成的文件会落盘到 &lt;dir&gt;。
 * <p>
 * 参数约定（通过 {@code --rpc_out=<dir>:param1=value1,param2=value2} 传入，见
 * {@link CodeGeneratorRequest#getParameter()}）：
 * <ul>
 *   <li>{@code java_package_override=...}：覆盖 option java_package（不传则用 proto 内的 option）</li>
 * </ul>
 * 消息类由标准 {@code protoc --java_out} 生成，本插件只产框架接入胶水。
 */
public class RpcProtocPlugin {

    public static void main(String[] args) throws IOException {
        run(System.in, System.out);
    }

    /** 可测试入口：从 in 读 request，向 out 写 response。 */
    public static void run(InputStream in, OutputStream out) throws IOException {
        CodeGeneratorRequest request = CodeGeneratorRequest.parseFrom(in);
        CodeGeneratorResponse response = generate(request);
        response.writeTo(out);
    }

    public static CodeGeneratorResponse generate(CodeGeneratorRequest request) {
        CodeGeneratorResponse.Builder resp = CodeGeneratorResponse.newBuilder();
        String parameter = request.getParameter();
        String javaPackageOverride = parseParam(parameter, "java_package_override");

        // protoc 把所有传入文件（含依赖）都放在 protoFileList 中，filesToGenerate 列出本次要生成的
        for (String fileName : request.getFileToGenerateList()) {
            FileDescriptorProto file = findFile(request, fileName);
            if (file == null) continue;
            String javaPackage = javaPackageOverride != null
                    ? javaPackageOverride
                    : resolveJavaPackage(file);
            String outerClass = resolveOuterClass(file);
            for (ServiceDescriptorProto service : file.getServiceList()) {
                String serviceName = stripServiceSuffix(service.getName());
                RpcStubGenerator gen = new RpcStubGenerator(javaPackage, serviceName, outerClass);
                String src = gen.generate(service);
                String relPath = javaPackage.replace('.', '/') + "/" + serviceName + "Stubs.java";
                resp.addFile(CodeGeneratorResponse.File.newBuilder()
                        .setName(relPath)
                        .setContent(src)
                        .build());
            }
        }
        return resp.build();
    }

    private static FileDescriptorProto findFile(CodeGeneratorRequest request, String name) {
        for (FileDescriptorProto f : request.getProtoFileList()) {
            if (name.equals(f.getName())) return f;
        }
        return null;
    }

    /** option java_package，没有则用 proto package，再没有则 default。 */
    private static String resolveJavaPackage(FileDescriptorProto file) {
        if (file.hasOptions() && file.getOptions().hasJavaPackage()) {
            return file.getOptions().getJavaPackage();
        }
        if (!file.getPackage().isEmpty()) {
            return file.getPackage();
        }
        return "rpc.generated";
    }

    /** option java_outer_classname，没有则由文件名转 PascalCase。 */
    private static String resolveOuterClass(FileDescriptorProto file) {
        if (file.hasOptions() && file.getOptions().hasJavaOuterClassname()) {
            return file.getOptions().getJavaOuterClassname();
        }
        String base = file.getName();
        int slash = base.lastIndexOf('/');
        if (slash >= 0) base = base.substring(slash + 1);
        int dot = base.lastIndexOf('.');
        if (dot > 0) base = base.substring(0, dot);
        return toPascalCase(base) + "Proto";
    }

    /** service 名常见带 Service 后缀；生成器内部已拼 Service 后缀，这里避免重复。 */
    private static String stripServiceSuffix(String name) {
        if (name.endsWith("Service")) return name.substring(0, name.length() - "Service".length());
        return name;
    }

    private static String toPascalCase(String s) {
        if (s == null || s.isEmpty()) return s;
        StringBuilder sb = new StringBuilder();
        boolean cap = true;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '_' || c == '-' || c == '.') { cap = true; continue; }
            sb.append(cap ? Character.toUpperCase(c) : c);
            cap = false;
        }
        return sb.toString();
    }

    /** "k1=v1,k2=v2" 形式参数取值。 */
    private static String parseParam(String parameter, String key) {
        if (parameter == null || parameter.isEmpty()) return null;
        for (String kv : parameter.split(",")) {
            int eq = kv.indexOf('=');
            if (eq > 0 && kv.substring(0, eq).trim().equals(key)) {
                return kv.substring(eq + 1).trim();
            }
        }
        return null;
    }
}
