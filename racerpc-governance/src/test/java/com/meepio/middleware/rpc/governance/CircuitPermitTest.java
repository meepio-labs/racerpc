package com.meepio.middleware.rpc.governance;

import com.meepio.middleware.rpc.governance.CircuitBreaker.Permit;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.Test;
import static org.junit.Assert.*;

public class CircuitPermitTest {
    private final AtomicLong now = new AtomicLong();
    private final String key = "service";
    private final Exception failure = new Exception("unavailable");

    @Test
    public void onlyCurrentProbeCanReopenOrRecover() {
        SlidingWindowCircuitBreaker cb = new SlidingWindowCircuitBreaker(1, 160, 50, 1, now::get);
        Permit stale = cb.acquire(key);
        cb.acquire(key).finish(0, failure);
        assertNull(cb.acquire(key));
        now.set(50);
        List<Permit> accepted = IntStream.range(0, 32).parallel().mapToObj(i -> cb.acquire(key))
                .filter(Objects::nonNull).collect(Collectors.toList());
        assertEquals(1, accepted.size());
        stale.finish(0, null);
        assertEquals(CircuitState.HALF_OPEN, cb.state(key));
        accepted.get(0).finish(0, failure);
        assertEquals(CircuitState.OPEN, cb.state(key));
        now.set(99);
        assertNull(cb.acquire(key));
        now.set(100);
        Permit ignored = cb.acquire(key);
        ignored.ignore();
        Permit next = cb.acquire(key);
        assertNotNull(next);
        ignored.finish(0, failure);
        next.finish(0, null);
        assertEquals(CircuitState.CLOSED, cb.state(key));
        assertNotNull(cb.acquire(key));
    }

    @Test
    public void expiredSamplesDropAndNewSamplesCountExactlyOnce() {
        SlidingWindowCircuitBreaker cb = new SlidingWindowCircuitBreaker(0.5, 160, 50, 2, now::get);
        cb.acquire(key).finish(0, failure);
        now.set(160);
        Permit first = cb.acquire(key);
        first.finish(0, failure);
        first.finish(0, failure);
        cb.acquire(key).ignore();
        assertEquals(CircuitState.CLOSED, cb.state(key));
        cb.acquire(key).finish(0, null);
        assertEquals(CircuitState.OPEN, cb.state(key));
    }
}
