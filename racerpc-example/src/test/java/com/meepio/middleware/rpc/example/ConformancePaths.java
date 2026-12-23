package com.meepio.middleware.rpc.example;

import java.io.File;

/**
 * 跨语言 conformance 测试的路径解析。
 * <p>
 * 所有路径都基于系统属性 {@code rpc.project.root}（指向仓库根目录，含 racerpc-go / racerpc-node / racerpc-python）。
 * 该属性由 racerpc-example 的 surefire 插件默认注入为 {@code ${project.basedir}/..}，
 * CI 或本地可通过 {@code -Drpc.project.root=...} 覆盖。
 * <p>
 * Go conformance 二进制由 CI 编排脚本构建到 {@code <root>/racerpc-go/build/racerpc-conformance}，
 * 本地若在 /tmp/racerpc-conformance 也存在则优先使用（兼容旧脚本）。
 */
public final class ConformancePaths {

    private ConformancePaths() {
    }

    /** 仓库根目录。 */
    public static File projectRoot() {
        String root = System.getProperty("rpc.project.root");
        if (root == null || root.isEmpty()) {
            throw new IllegalStateException(
                    "system property rpc.project.root not set; surefire should inject it, "
                            + "or pass -Drpc.project.root=<repo-root>");
        }
        File f = new File(root).getAbsoluteFile();
        if (!f.isDirectory()) {
            throw new IllegalStateException("rpc.project.root not a directory: " + f);
        }
        return f;
    }

    /** Go conformance 二进制：优先仓库内 build 目录，回退 /tmp/racerpc-conformance。 */
    public static String goConformanceBin() {
        File inTree = new File(projectRoot(), "racerpc-go/build/racerpc-conformance");
        if (inTree.exists()) {
            return inTree.getAbsolutePath();
        }
        File tmp = new File("/tmp/racerpc-conformance");
        if (tmp.exists()) {
            return tmp.getAbsolutePath();
        }
        return inTree.getAbsolutePath(); // 返回期望路径，assumeXxx 会给出构建提示
    }

    /** Node conformance 脚本路径。 */
    public static String nodeConformanceScript() {
        return new File(projectRoot(), "racerpc-node/cmd/conformance.js").getAbsolutePath();
    }

    /** racerpc-node 根目录（用于检查 node_modules/protobufjs）。 */
    public static File nodeRoot() {
        return new File(projectRoot(), "racerpc-node").getAbsoluteFile();
    }

    /** Python 解释器路径（venv）。 */
    public static String pythonBin() {
        return new File(projectRoot(), "racerpc-python/.venv/bin/python").getAbsolutePath();
    }

    /** Python conformance 脚本路径。 */
    public static String pythonConformanceScript() {
        return new File(projectRoot(), "racerpc-python/cmd/conformance.py").getAbsolutePath();
    }
}
