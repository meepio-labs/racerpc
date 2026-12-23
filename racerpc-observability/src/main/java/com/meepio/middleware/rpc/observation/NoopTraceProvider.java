package com.meepio.middleware.rpc.observation;

/**
 * 空实现 TraceProvider，不做任何追踪。
 */
public class NoopTraceProvider implements TraceProvider {

    @Override
    public TraceSpan startSpan(String name) {
        return NoopTraceSpan.INSTANCE;
    }

    @Override
    public String type() {
        return "noop";
    }

    static class NoopTraceSpan implements TraceSpan {
        static final NoopTraceSpan INSTANCE = new NoopTraceSpan();

        @Override
        public void tag(String key, String value) { }

        @Override
        public void record(Throwable t) { }

        @Override
        public void close() { }
    }
}
