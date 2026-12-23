package com.meepio.middleware.rpc.example.consumer;

import com.meepio.middleware.rpc.core.ServiceKeyUtil;
import com.meepio.middleware.rpc.example.api.HelloService;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.registry.RegisterOptions;
import com.meepio.middleware.rpc.registry.Registry;
import com.meepio.middleware.rpc.registry.StaticRegistry;
import com.meepio.middleware.rpc.spring.EnableRpc;
import com.meepio.middleware.rpc.spring.RpcReferenced;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Consumer 启动类，启动后自动发起一次 RPC 调用验证连通性。
 */
@SpringBootApplication
@EnableRpc
public class ConsumerApplication {

    @Bean
    public CommandLineRunner runner(HelloCaller caller, Registry registry,
                                    @Value("${demo.provider-port:0}") int localProviderPort) {
        return args -> {
            if (registry instanceof StaticRegistry && localProviderPort > 0) {
                String key = ServiceKeyUtil.build("default", HelloService.class.getName(), "1.0.0");
                registry.register(new InstanceInfo().setServiceKey(key).setHost("127.0.0.1").setPort(localProviderPort),
                        RegisterOptions.defaultInstance());
            }
            HelloService.HelloResp resp = caller.call("RaceRPC");
            System.out.println("[CONSUMER] rpc result: " + resp.getMessage());
        };
    }

    public static void main(String[] args) {
        new SpringApplicationBuilder(ConsumerApplication.class)
                .properties("spring.profiles.default=consumer").run(args);
    }

    @RestController
    public static class HelloCaller {
        @RpcReferenced(interfaceClass = HelloService.class, group = "default", version = "1.0.0",
                timeoutMillis = 3000, cluster = "failfast")
        private HelloService helloService;

        @GetMapping("/hello")
        public HelloService.HelloResp call(@RequestParam(value = "name", defaultValue = "RaceRPC") String name) {
            return helloService.sayHello(new HelloService.HelloReq(name));
        }
    }
}
