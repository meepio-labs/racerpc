package com.meepio.middleware.rpc.governance.sentinel;

import org.springframework.boot.context.properties.ConfigurationProperties;
import java.util.ArrayList;
import java.util.List;

@ConfigurationProperties("rpc.governance.sentinel")
public class SentinelProviderProperties {
    private boolean enabled;
    private List<Rule> rules = new ArrayList<>();

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public List<Rule> getRules() { return rules; }
    public void setRules(List<Rule> rules) { this.rules = rules; }

    public static class Rule {
        private String serviceKey;
        private String method;
        private Integer qps;

        public String getServiceKey() { return serviceKey; }
        public void setServiceKey(String serviceKey) { this.serviceKey = serviceKey; }
        public String getMethod() { return method; }
        public void setMethod(String method) { this.method = method; }
        public Integer getQps() { return qps; }
        public void setQps(Integer qps) { this.qps = qps; }
    }
}
