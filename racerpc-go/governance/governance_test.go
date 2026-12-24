package governance

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
)

type testRpcError struct {
	code string
}

func (e testRpcError) Error() string { return e.code }

func (e testRpcError) RpcCode() string { return e.code }

// 令牌桶：容量2，前两次成功第三次拒绝（与 Java GovernanceIntegrationTest 语义一致）。
func TestTokenBucketRejectsWhenExhausted(t *testing.T) {
	rl := NewTokenBucketRateLimiter(2, 1) // 容量2，每秒补1（测试瞬时不动用补充）
	if !rl.TryAcquire("svc", 1) {
		t.Fatal("first acquire should succeed")
	}
	if !rl.TryAcquire("svc", 1) {
		t.Fatal("second acquire should succeed")
	}
	if rl.TryAcquire("svc", 1) {
		t.Fatal("third acquire should be rejected (bucket exhausted)")
	}
}

// 令牌桶补充：等待足够时间后令牌恢复。
func TestTokenBucketRefills(t *testing.T) {
	rl := NewTokenBucketRateLimiter(1, 1000) // 容量1，每秒补1000
	rl.TryAcquire("svc", 1)
	// 等补充（>1ms 即可补 1 个）
	time.Sleep(5 * time.Millisecond)
	if !rl.TryAcquire("svc", 1) {
		t.Fatal("should refill after wait")
	}
}

// 熔断：连续失败达阈值 → OPEN → 短路；冷却后 HALF_OPEN 放行探测；成功 → CLOSED。
func TestCircuitBreakerOpenAndRecover(t *testing.T) {
	cb := NewSlidingWindowCircuitBreaker(0.5, time.Second, 100*time.Millisecond, 2)
	key := "svc"

	// 2 次失败，错误率 100% ≥ 0.5 且 total≥minRequests → OPEN
	cb.OnError(key, 1)
	if cb.State(key) != StateClosed {
		t.Fatalf("after 1 error should still closed, got %v", cb.State(key))
	}
	cb.OnError(key, 1)
	if cb.State(key) != StateOpen {
		t.Fatalf("after 2 errors should be open, got %v", cb.State(key))
	}
	// OPEN 时短路
	if cb.AllowRequest(key) {
		t.Fatal("should reject when open")
	}
	// 等冷却
	time.Sleep(120 * time.Millisecond)
	// 转 HALF_OPEN，放行探测
	if !cb.AllowRequest(key) {
		t.Fatal("should allow probe after cooldown")
	}
	if cb.State(key) != StateHalfOpen {
		t.Fatalf("should be half-open after probe allowed, got %v", cb.State(key))
	}
	// 探测成功 → CLOSED
	cb.OnSuccess(key, 1)
	if cb.State(key) != StateClosed {
		t.Fatalf("should be closed after probe success, got %v", cb.State(key))
	}
}

// 熔断 HALF_OPEN 探测失败 → 重回 OPEN。
func TestCircuitBreakerHalfOpenIgnoredErrorAllowsNextProbe(t *testing.T) {
	cb := NewSlidingWindowCircuitBreaker(0.5, time.Second, 30*time.Millisecond, 1)
	key := "svc"
	cb.OnError(key, 1)
	time.Sleep(40 * time.Millisecond)
	if !cb.AllowRequest(key) {
		t.Fatal("cooldown should allow a probe")
	}
	cb.OnIgnored(key)
	if cb.State(key) != StateOpen {
		t.Fatalf("ignored probe should reopen, got %v", cb.State(key))
	}
	if !cb.AllowRequest(key) {
		t.Fatal("ignored probe should preserve the elapsed cooldown")
	}
}

func TestCircuitBreakerHalfOpenFailReopens(t *testing.T) {
	cb := NewSlidingWindowCircuitBreaker(0.5, time.Second, 50*time.Millisecond, 1)
	key := "svc"
	cb.OnError(key, 1) // OPEN
	time.Sleep(60 * time.Millisecond)
	cb.AllowRequest(key) // HALF_OPEN
	cb.OnError(key, 1)   // 探测失败
	if cb.State(key) != StateOpen {
		t.Fatalf("should reopen after probe fail, got %v", cb.State(key))
	}
}

// 重试：首次失败，重试成功（failover）。
func TestRetrySucceedsOnRetry(t *testing.T) {
	var calls int32
	call := func(ctx context.Context, out proto.Message) error {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			return testRpcError{code: "NETWORK"}
		}
		return nil
	}
	opts := CallOptions{Timeout: time.Second, Retries: 2, RetryInterval: time.Millisecond, Idempotent: true}
	err := InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("expected 2 calls, got %d", calls)
	}
}

// 重试：全部失败，返回最后错误。
func TestRetryExhausted(t *testing.T) {
	var calls int32
	call := func(ctx context.Context, out proto.Message) error {
		atomic.AddInt32(&calls, 1)
		return testRpcError{code: "TIMEOUT"}
	}
	opts := CallOptions{Timeout: time.Second, Retries: 1, RetryInterval: time.Millisecond, Idempotent: true}
	err := InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if err == nil {
		t.Fatal("expected error after retries exhausted")
	}
	if calls != 2 {
		t.Fatalf("expected 2 calls, got %d", calls)
	}
}

func TestExpiredContextSkipsCallAndCircuitSample(t *testing.T) {
	cb := NewSlidingWindowCircuitBreaker(0.5, time.Second, time.Hour, 1)
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancel()

	var calls int32
	call := func(context.Context, proto.Message) error {
		atomic.AddInt32(&calls, 1)
		return testRpcError{code: "NETWORK"}
	}
	opts := CallOptions{Timeout: time.Second, CircuitBreaker: cb}
	err := InvokeWithGovernance(ctx, "svc", opts, call, nil)
	if err == nil {
		t.Fatal("expected an expired-context error")
	}
	if atomic.LoadInt32(&calls) != 0 {
		t.Fatalf("an expired deadline should not invoke the call, got %d call(s)", calls)
	}
	if cb.State("svc") != StateClosed {
		t.Fatal("an expired deadline should not contribute a circuit sample")
	}
}

func TestRetryWaitIsBoundedByOverallDeadline(t *testing.T) {
	var calls int32
	call := func(context.Context, proto.Message) error {
		atomic.AddInt32(&calls, 1)
		return testRpcError{code: "NETWORK"}
	}
	opts := CallOptions{
		Timeout:       40 * time.Millisecond,
		Retries:       4,
		RetryInterval: time.Second,
		Idempotent:    true,
	}
	started := time.Now()
	err := InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if err == nil {
		t.Fatal("expected the deadline to end the retry loop")
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("retry wait exceeded the overall deadline: %s", elapsed)
	}
	if atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("deadline should expire during the retry wait, got %d calls", calls)
	}
}

func TestCircuitSamplesOnlyConfiguredFinalErrors(t *testing.T) {
	cb := NewSlidingWindowCircuitBreaker(0.5, time.Second, time.Hour, 1)
	call := func(context.Context, proto.Message) error {
		return testRpcError{code: "BAD_REQUEST"}
	}
	opts := CallOptions{Timeout: time.Second, CircuitBreaker: cb}
	_ = InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if cb.State("svc") != StateClosed {
		t.Fatal("an unconfigured final error should not open the circuit")
	}

	call = func(context.Context, proto.Message) error {
		return testRpcError{code: "LIMIT"}
	}
	opts.RecordOn = []string{"LIMIT"}
	_ = InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if cb.State("svc") != StateOpen {
		t.Fatal("a configured final error should open the circuit")
	}
}

func TestRetryRequiresIdempotentCall(t *testing.T) {
	var calls int32
	call := func(ctx context.Context, out proto.Message) error {
		atomic.AddInt32(&calls, 1)
		return testRpcError{code: "NETWORK"}
	}
	opts := CallOptions{Timeout: time.Second, Retries: 3}
	_ = InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if calls != 1 {
		t.Fatalf("non-idempotent call should run once, got %d", calls)
	}
}

func TestRetrySkipsBusinessError(t *testing.T) {
	var calls int32
	call := func(ctx context.Context, out proto.Message) error {
		atomic.AddInt32(&calls, 1)
		return testRpcError{code: "BAD_REQUEST"}
	}
	opts := CallOptions{Timeout: time.Second, Retries: 3, Idempotent: true}
	_ = InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if calls != 1 {
		t.Fatalf("business error should not be retried, got %d", calls)
	}
}

func TestCircuitRecordsOneSamplePerLogicalCall(t *testing.T) {
	cb := NewSlidingWindowCircuitBreaker(0.5, time.Second, time.Hour, 2)
	var calls int32
	call := func(ctx context.Context, out proto.Message) error {
		atomic.AddInt32(&calls, 1)
		return testRpcError{code: "NETWORK"}
	}
	opts := CallOptions{
		Timeout:        time.Second,
		Retries:        2,
		Idempotent:     true,
		CircuitBreaker: cb,
	}
	_ = InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if calls != 3 {
		t.Fatalf("expected three attempts, got %d", calls)
	}
	if cb.State("svc") != StateClosed {
		t.Fatal("one logical call should contribute one sample, below min requests")
	}
}

// 熔断 + 重试组合：开路时直接短路，不发起调用。
func TestInvokeShortCircuitsOnOpenCircuit(t *testing.T) {
	cb := NewSlidingWindowCircuitBreaker(0.5, time.Second, time.Hour, 1)
	cb.OnError("svc", 1) // OPEN（cooldown 1h 不会自动恢复）
	var calls int32
	call := func(ctx context.Context, out proto.Message) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}
	opts := CallOptions{Timeout: time.Second, Retries: 3, CircuitBreaker: cb}
	err := InvokeWithGovernance(context.Background(), "svc", opts, call, nil)
	if err == nil {
		t.Fatal("expected circuit-open error")
	}
	if atomic.LoadInt32(&calls) != 0 {
		t.Fatalf("expected 0 calls when circuit open, got %d", calls)
	}
}
