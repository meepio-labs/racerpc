package com.meepio.middleware.rpc.example;

import java.io.IOException;
import java.net.ServerSocket;

/** 测试端口分配：向系统申请空闲端口，避免固定端口在用例之间互相冲突。 */
final class TestPorts {

    private TestPorts() {
    }

    static int free() {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("no free port available", e);
        }
    }
}
