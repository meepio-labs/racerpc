package com.meepio.middleware.rpc.codegen.maven;

import com.google.protobuf.compiler.PluginProtos.CodeGeneratorRequest;
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorResponse;
import com.meepio.middleware.rpc.codegen.RpcProtocPlugin;
import org.apache.maven.plugin.AbstractMojo;
import org.apache.maven.plugin.MojoExecutionException;
import org.apache.maven.plugins.annotations.LifecyclePhase;
import org.apache.maven.plugins.annotations.Mojo;
import org.apache.maven.plugins.annotations.Parameter;
import org.apache.maven.project.MavenProject;
import org.codehaus.plexus.util.FileUtils;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;

/**
 * 调用 {@link RpcProtocPlugin} 处理 protoc 产物，生成框架 Stub/Skeleton。
 * <p>
 * 用法（业务 pom）：
 * <pre>
 * &lt;plugin&gt;
 *   &lt;groupId&gt;com.meepio.middleware&lt;/groupId&gt;
 *   &lt;artifactId&gt;racerpc-codegen-maven-plugin&lt;/artifactId&gt;
 *   &lt;version&gt;1.0-SNAPSHOT&lt;/version&gt;
 *   &lt;executions&gt;
 *     &lt;execution&gt;
 *       &lt;goals&gt;&lt;goal&gt;generate&lt;/goal&gt;&lt;/goals&gt;
 *       &lt;configuration&gt;
 *         &lt;protoSourceDir&gt;${project.basedir}/src/main/proto&lt;/protoSourceDir&gt;
 *         &lt;javaOut&gt;${project.build.directory}/generated-sources/rpc&lt;/javaOut&gt;
 *       &lt;/configuration&gt;
 *     &lt;/execution&gt;
 *   &lt;/executions&gt;
 * &lt;/plugin&gt;
 * </pre>
 * <p>
 * 本 Mojo 直接复用 protoc 已解析的 FileDescriptor（通过内嵌调起 RpcProtocPlugin.generate），
 * 不强依赖外部 protoc 可执行文件——业务侧用任意方式（protobuf-maven-plugin / protoc 手动）
 * 编译 .proto 出 DescriptorSet 即可。当配置 {@code descriptorSet} 时从该文件读取；
 * 否则按 {@code protoSourceDir} 用 protoc 生成 DescriptorSet 后再处理。
 */
@Mojo(name = "generate", defaultPhase = LifecyclePhase.GENERATE_SOURCES)
public class RpcCodegenMojo extends AbstractMojo {

    @Parameter(defaultValue = "${project}", readonly = true, required = true)
    private MavenProject project;

    /** .proto 源码目录。 */
    @Parameter
    private File protoSourceDir;

    /** 生成 Java 源码输出目录。 */
    @Parameter(defaultValue = "${project.build.directory}/generated-sources/rpc")
    private File javaOut;

    /**
     * 可选：protoc 预生成的 FileDescriptorSet 路径。提供时直接据此生成，跳过 protoc 调用。
     * 与 protobuf-maven-plugin 配合时最常用：让 protobuf-maven-plugin 出 descriptorSet，
     * 本插件再读它出框架代码。
     */
    @Parameter
    private File descriptorSet;

    /** 可选：protoc 可执行文件路径，默认从 PATH 找。 */
    @Parameter
    private String protocExecutable;

    /** 覆盖 java_package（对应 protoc 插件参数 java_package_override）。 */
    @Parameter
    private String javaPackageOverride;

    /** 是否把生成目录加入 compile source root。 */
    @Parameter(defaultValue = "true")
    private boolean addCompileSourceRoot = true;

    @Override
    public void execute() throws MojoExecutionException {
        if (javaOut == null) {
            throw new MojoExecutionException("javaOut not configured");
        }
        if (!javaOut.exists() && !javaOut.mkdirs()) {
            throw new MojoExecutionException("cannot create javaOut: " + javaOut);
        }

        CodeGeneratorRequest request;
        try {
            request = descriptorSet != null
                    ? buildRequestFromDescriptorSet(descriptorSet)
                    : buildRequestFromProtoc();
        } catch (Exception e) {
            throw new MojoExecutionException("build CodeGeneratorRequest failed", e);
        }

        CodeGeneratorResponse response = RpcProtocPlugin.generate(request);

        int count = 0;
        for (CodeGeneratorResponse.File f : response.getFileList()) {
            File target = new File(javaOut, f.getName());
            File parent = target.getParentFile();
            if (!parent.exists() && !parent.mkdirs()) {
                throw new MojoExecutionException("cannot mkdir " + parent);
            }
            try (OutputStream os = new FileOutputStream(target)) {
                os.write(f.getContent().getBytes("UTF-8"));
            } catch (IOException e) {
                throw new MojoExecutionException("write generated file failed: " + target, e);
            }
            count++;
            getLog().info("generated " + target);
        }
        getLog().info("racerpc-codegen: generated " + count + " stub file(s) into " + javaOut);

        if (addCompileSourceRoot) {
            project.addCompileSourceRoot(javaOut.getAbsolutePath());
        }
    }

    /** 从 protoc --descriptor_set_out 产物构造 CodeGeneratorRequest。 */
    private CodeGeneratorRequest buildRequestFromDescriptorSet(File dsFile) throws Exception {
        com.google.protobuf.DescriptorProtos.FileDescriptorSet set;
        try (FileInputStream in = new FileInputStream(dsFile)) {
            set = com.google.protobuf.DescriptorProtos.FileDescriptorSet.parseFrom(in);
        }
        CodeGeneratorRequest.Builder req = CodeGeneratorRequest.newBuilder();
        if (javaPackageOverride != null) {
            req.setParameter("java_package_override=" + javaPackageOverride);
        }
        // 全部文件标记为待生成（业务通常只放目标 .proto 进 descriptorSet）
        for (com.google.protobuf.DescriptorProtos.FileDescriptorProto f : set.getFileList()) {
            req.addProtoFile(f);
            req.addFileToGenerate(f.getName());
        }
        return req.build();
    }

    /** 没有现成 descriptorSet 时，调起 protoc 生成。 */
    private CodeGeneratorRequest buildRequestFromProtoc() throws Exception {
        if (protoSourceDir == null || !protoSourceDir.isDirectory()) {
            throw new MojoExecutionException("protoSourceDir not found: " + protoSourceDir);
        }
        String protoc = protocExecutable != null ? protocExecutable : resolveProtoc();
        File tmpSet = File.createTempFile("racerpc-codegen", ".desc");
        tmpSet.deleteOnExit();
        List<String> cmd = new ArrayList<String>();
        cmd.add(protoc);
        cmd.add("--proto_path=" + protoSourceDir.getAbsolutePath());
        cmd.add("--descriptor_set_out=" + tmpSet.getAbsolutePath());
        cmd.add("--include_imports");
        @SuppressWarnings("unchecked")
        List<File> protos = (List<File>) FileUtils.getFiles(protoSourceDir, "*.proto", null);
        for (File p : protos) {
            cmd.add(p.getAbsolutePath());
        }
        getLog().info("invoke protoc: " + cmd);
        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true);
        Process proc = pb.start();
        String out = readAll(proc.getInputStream());
        int code = proc.waitFor();
        if (code != 0) {
            throw new MojoExecutionException("protoc failed (exit " + code + "): " + out);
        }
        return buildRequestFromDescriptorSet(tmpSet);
    }

    private String resolveProtoc() throws MojoExecutionException {
        String found = null;
        for (String candidate : new String[]{"protoc", "/usr/local/bin/protoc", "/opt/homebrew/bin/protoc"}) {
            try {
                Process p = new ProcessBuilder(candidate, "--version").redirectErrorStream(true).start();
                if (p.waitFor() == 0) { found = candidate; break; }
            } catch (IOException e) {
                // try next
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new MojoExecutionException("interrupted resolving protoc", e);
            }
        }
        if (found == null) {
            throw new MojoExecutionException("protoc not found; install it or set <protocExecutable>");
        }
        return found;
    }

    private static String readAll(java.io.InputStream in) throws IOException {
        java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) > 0) bos.write(buf, 0, n);
        return new String(bos.toByteArray(), "UTF-8");
    }
}
