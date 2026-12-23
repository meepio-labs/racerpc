package com.meepio.middleware.rpc.governance.sentinel;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "rpc.governance.sentinel", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(SentinelProviderProperties.class)
public class SentinelProviderAutoConfiguration {
    @Bean
    public SentinelProviderAdmission sentinelProviderAdmission(SentinelProviderProperties properties) {
        return new SentinelProviderAdmission(properties.getRules());
    }
}
