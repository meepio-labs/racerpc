package com.meepio.middleware.rpc.governance.provider;

import com.meepio.middleware.rpc.governance.RateLimiter;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import org.junit.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

public class RateLimitFilterTest {

    @Test
    public void metricsFailureDoesNotBlockAdmittedRequest() {
        AtomicInteger delegated = new AtomicInteger();
        RateLimitFilter filter = new RateLimitFilter(
                limiter(true),
                frame -> delegated.incrementAndGet(),
                new SerializerFactory(),
                null);
        filter.setMetricsProvider(new ThrowingMetrics());

        filter.accept(request());

        assertEquals(1, delegated.get());
    }

    @Test
    public void metricsFailureDoesNotSuppressLimitResponse() {
        AtomicInteger delegated = new AtomicInteger();
        AtomicReference<Frame> rejected = new AtomicReference<Frame>();
        RateLimitFilter filter = new RateLimitFilter(
                limiter(false),
                frame -> delegated.incrementAndGet(),
                new SerializerFactory(),
                frame -> {
                    rejected.set(frame);
                    return null;
                });
        filter.setMetricsProvider(new ThrowingMetrics());

        filter.accept(request());

        assertEquals(0, delegated.get());
        assertNotNull(rejected.get());
        assertEquals(FrameType.RESPONSE, rejected.get().getFrameType());
        assertNotNull(rejected.get().getAttachment("error"));
    }

    private static Frame request() {
        return new Frame()
                .setFrameType(FrameType.REQUEST)
                .setSerializeType(SerializeType.HESSIAN2)
                .setRequestId(11L)
                .addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, "svc.A");
    }

    private static RateLimiter limiter(final boolean allow) {
        return new RateLimiter() {
            @Override
            public boolean tryAcquire(String key, int permits) {
                return allow;
            }

            @Override
            public String type() {
                return "test";
            }
        };
    }

    private static final class ThrowingMetrics implements MetricsProvider {
        @Override
        public void incrementCounter(String name, Map<String, String> tags) {
            throw new IllegalStateException("exporter unavailable");
        }

        @Override
        public void recordHistogram(String name, long value, Map<String, String> tags) {
            throw new IllegalStateException("exporter unavailable");
        }

        @Override
        public void setGauge(String name, double value, Map<String, String> tags) {
            throw new IllegalStateException("exporter unavailable");
        }

        @Override
        public String type() {
            return "throwing";
        }
    }
}
