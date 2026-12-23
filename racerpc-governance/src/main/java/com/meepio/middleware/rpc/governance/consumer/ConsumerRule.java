package com.meepio.middleware.rpc.governance.consumer;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.governance.SlidingWindowCircuitBreaker;
import java.util.EnumSet;
import java.util.Set;

/** A complete service default or method override. An omitted circuit or fallback is disabled. */
public class ConsumerRule {
    private String serviceKey;
    private String method;
    private Circuit circuit;
    private String fallbackBean;
    private Set<RpcErrorCode> fallbackOn;

    public String getServiceKey() { return serviceKey; }
    public void setServiceKey(String value) { serviceKey = value; }
    public String getMethod() { return method; }
    public void setMethod(String value) { method = value; }
    public Circuit getCircuit() { return circuit; }
    public void setCircuit(Circuit value) { circuit = value; }
    public String getFallbackBean() { return fallbackBean; }
    public void setFallbackBean(String value) { fallbackBean = value; }
    public Set<RpcErrorCode> getFallbackOn() { return fallbackOn; }
    public void setFallbackOn(Set<RpcErrorCode> value) { fallbackOn = value; }

    public static class Circuit {
        private long windowMillis = 10000;
        private int minRequests = 20;
        private double errorRateThreshold = 0.5;
        private long cooldownMillis = 5000;
        private Set<RpcErrorCode> recordOn = EnumSet.of(RpcErrorCode.NETWORK, RpcErrorCode.TIMEOUT);

        public long getWindowMillis() { return windowMillis; }
        public void setWindowMillis(long value) { windowMillis = value; }
        public int getMinRequests() { return minRequests; }
        public void setMinRequests(int value) { minRequests = value; }
        public double getErrorRateThreshold() { return errorRateThreshold; }
        public void setErrorRateThreshold(double value) { errorRateThreshold = value; }
        public long getCooldownMillis() { return cooldownMillis; }
        public void setCooldownMillis(long value) { cooldownMillis = value; }
        public Set<RpcErrorCode> getRecordOn() { return recordOn; }
        public void setRecordOn(Set<RpcErrorCode> value) { recordOn = value; }

        SlidingWindowCircuitBreaker create() {
            return new SlidingWindowCircuitBreaker(errorRateThreshold, windowMillis, cooldownMillis, minRequests);
        }
    }
}
