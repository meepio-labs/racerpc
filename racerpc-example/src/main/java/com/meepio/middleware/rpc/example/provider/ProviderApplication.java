package com.meepio.middleware.rpc.example.provider;

import com.meepio.middleware.rpc.spring.EnableRpc;
import com.meepio.middleware.rpc.example.quickstart.EchoDemo;
import org.springframework.context.annotation.Bean;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Provider 启动类。
 * 默认加载 provider 配置并监听本地调试用的 RPC 端口。
 */
@SpringBootApplication
@EnableRpc
public class ProviderApplication {
    @Bean
    public EchoDemo.Provider echoService() {
        return new EchoDemo.Provider();
    }

    public static void main(String[] args) {
        new SpringApplicationBuilder(ProviderApplication.class)
                .properties("spring.profiles.default=provider").run(args);
    }
}
