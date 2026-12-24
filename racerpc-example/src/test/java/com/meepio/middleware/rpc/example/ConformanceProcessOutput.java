package com.meepio.middleware.rpc.example;

import java.io.BufferedReader;
import java.io.IOException;

/**
 * 读取 conformance Provider 进程的输出。
 * <p>
 * Provider 在绑定端口前后可能打印日志（例如未配置认证的启动告警、框架启动信息），
 * 因此不能把 stdout 的第一行当成 READY，需要跳过这些日志行继续读。
 */
final class ConformanceProcessOutput {

    /** 最多跳过的日志行数，避免 Provider 异常刷屏时无限读取。 */
    private static final int MAX_SKIPPED_LINES = 200;

    private ConformanceProcessOutput() {
    }

    /**
     * 一直读到 READY 行为止。
     *
     * @return READY 行；进程提前退出或超过跳过上限时返回 null
     */
    static String awaitReady(BufferedReader reader) throws IOException {
        for (int skipped = 0; skipped < MAX_SKIPPED_LINES; skipped++) {
            String line = reader.readLine();
            if (line == null) {
                return null;
            }
            if (line.startsWith("READY ")) {
                return line;
            }
        }
        return null;
    }
}
