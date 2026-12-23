package com.meepio.middleware.rpc.example.provider;

import com.meepio.middleware.rpc.example.api.HelloService;
import com.meepio.middleware.rpc.spring.RpcService;
import org.springframework.stereotype.Component;

/**
 * Provider 服务实现。
 */
@Component
@RpcService(interfaceClass = HelloService.class, group = "default", version = "1.0.0")
public class HelloServiceImpl implements HelloService {

    @Override
    public HelloResp sayHello(HelloReq req) {
        return new HelloResp("hello, " + req.getName() + " (from racerpc-provider)");
    }
}
