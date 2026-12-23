package com.meepio.middleware.rpc.example.api;

import java.io.Serializable;

/**
 * 示例服务接口。
 */
public interface HelloService {

    HelloResp sayHello(HelloReq req);

    class HelloReq implements Serializable {
        private static final long serialVersionUID = 1L;
        private String name;
        public HelloReq() {}
        public HelloReq(String name) { this.name = name; }
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
    }

    class HelloResp implements Serializable {
        private static final long serialVersionUID = 1L;
        private String message;
        public HelloResp() {}
        public HelloResp(String message) { this.message = message; }
        public String getMessage() { return message; }
        public void setMessage(String message) { this.message = message; }
    }
}
