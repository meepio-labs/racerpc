package com.meepio.middleware.rpc.governance.trace;

import com.meepio.middleware.rpc.cluster.ClusterInvoker;
import com.meepio.middleware.rpc.cluster.Invocation;
import com.meepio.middleware.rpc.cluster.InvocationOptions;
import com.meepio.middleware.rpc.observation.TraceProvider;
import com.meepio.middleware.rpc.observation.TraceSpan;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Consumer 端追踪装饰器：ID 格式、上下文沿用、钩子异常隔离。 */
public class TracingClusterInvokerTest {

    private static final String SERVICE_KEY = "default/demo.EchoService:1.0.0";

    @Test
    public void generatesCrossLanguageIdFormatWhenContextIsEmpty() {
        RecordingTracer tracer = new RecordingTracer();
        InvocationContext ctx = new InvocationContext();

        Object value = invoke(new TracingClusterInvoker(successfulInvoker("ok"), tracer), ctx).join();

        assertEquals("ok", value);
        assertTrue("traceId should be 32 hex chars: " + ctx.getTraceId(),
                ctx.getTraceId().matches("[0-9a-f]{32}"));
        assertTrue("spanId should be 16 hex chars: " + ctx.getSpanId(),
                ctx.getSpanId().matches("[0-9a-f]{16}"));
        assertEquals(Collections.singletonList(SERVICE_KEY + "#echo"), tracer.startedNames);
        assertTrue(tracer.spans.get(0).closed);
        assertNull(tracer.spans.get(0).error);
    }

    @Test
    public void keepsTraceIdsInjectedByUpstream() {
        RecordingTracer tracer = new RecordingTracer();
        InvocationContext ctx = new InvocationContext().setTraceId("abc").setSpanId("def");

        invoke(new TracingClusterInvoker(successfulInvoker("ok"), tracer), ctx).join();

        assertEquals("abc", ctx.getTraceId());
        assertEquals("def", ctx.getSpanId());
    }

    @Test
    public void recordsFailureAndClosesSpan() {
        RecordingTracer tracer = new RecordingTracer();
        invoke(new TracingClusterInvoker(failingInvoker(new IllegalStateException("boom")), tracer),
                new InvocationContext())
                .handle((value, error) -> null).join();

        assertNotNull(tracer.spans.get(0).error);
        assertTrue(tracer.spans.get(0).closed);
    }

    @Test
    public void tracerFailureDoesNotBreakTheCall() {
        RecordingTracer tracer = new RecordingTracer();
        tracer.failOnStart = true;

        Object value = invoke(new TracingClusterInvoker(successfulInvoker("ok"), tracer),
                new InvocationContext()).join();

        assertEquals("ok", value);
        assertTrue(tracer.spans.isEmpty());
    }

    private static CompletableFuture<Object> invoke(ClusterInvoker invoker, InvocationContext ctx) {
        Invocation invocation = new Invocation(SERVICE_KEY, "echo", new Class<?>[0], new Object[0],
                ctx, false, InvocationOptions.defaults());
        return invoker.invoke(Collections.emptyList(), invocation, (instance, call) -> null);
    }

    private static ClusterInvoker successfulInvoker(String result) {
        final String value = result;
        return new ClusterInvoker() {
            @Override
            public CompletableFuture<Object> invoke(java.util.List<com.meepio.middleware.rpc.registry.InstanceInfo> invokers,
                                                    Invocation invocation,
                                                    com.meepio.middleware.rpc.cluster.InvocationAction action) {
                return CompletableFuture.completedFuture((Object) value);
            }

            @Override
            public String type() {
                return "test";
            }
        };
    }

    private static ClusterInvoker failingInvoker(final Throwable error) {
        return new ClusterInvoker() {
            @Override
            public CompletableFuture<Object> invoke(java.util.List<com.meepio.middleware.rpc.registry.InstanceInfo> invokers,
                                                    Invocation invocation,
                                                    com.meepio.middleware.rpc.cluster.InvocationAction action) {
                return failedFuture(error);
            }

            @Override
            public String type() {
                return "test";
            }
        };
    }

    private static CompletableFuture<Object> failedFuture(Throwable error) {
        CompletableFuture<Object> future = new CompletableFuture<Object>();
        future.completeExceptionally(error);
        return future;
    }

    private static final class RecordingTracer implements TraceProvider {
        private final List<String> startedNames = new ArrayList<String>();
        private final List<RecordingSpan> spans = new ArrayList<RecordingSpan>();
        private boolean failOnStart;

        @Override
        public TraceSpan startSpan(String name) {
            if (failOnStart) {
                throw new IllegalStateException("tracer unavailable");
            }
            startedNames.add(name);
            RecordingSpan span = new RecordingSpan();
            spans.add(span);
            return span;
        }

        @Override
        public String type() {
            return "recording";
        }
    }

    private static final class RecordingSpan implements TraceSpan {
        private Throwable error;
        private boolean closed;

        @Override
        public void tag(String key, String value) {
        }

        @Override
        public void record(Throwable t) {
            this.error = t;
        }

        @Override
        public void close() {
            this.closed = true;
        }
    }
}
