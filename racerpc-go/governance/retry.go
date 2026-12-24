package governance

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/metrics"
	"google.golang.org/protobuf/proto"
)

// emitCircuit 上报当前熔断状态到指标。cb 为 nil 或状态查询失败时静默。
func emitCircuit(key string, cb *SlidingWindowCircuitBreaker) {
	if cb == nil {
		return
	}
	st := cb.State(key)
	name := "closed"
	switch st {
	case StateOpen:
		name = "open"
	case StateHalfOpen:
		name = "half_open"
	}
	metrics.CircuitState(key, name)
}

// CallOptions 单次调用的治理选项。
type CallOptions struct {
	Timeout       time.Duration // 单次调用超时；0 表示不限
	Retries       int           // failover 重试次数（不含首次）；0 = failfast
	RetryInterval time.Duration // 重试间隔
	// 可选：外部注入熔断器；nil 表示不熔断
	CircuitBreaker *SlidingWindowCircuitBreaker
}

// DefaultCallOptions 默认 failfast、3s 超时。
func DefaultCallOptions() CallOptions {
	return CallOptions{Timeout: 3 * time.Second, Retries: 0}
}

// CallFunc 是底层一次调用（不含治理）的签名。
// 返回值 out 由调用方传入（proto.Message 指针），err 为本次错误。
type CallFunc func(ctx context.Context, out proto.Message) error

// InvokeWithGovernance 在底层调用外包超时 + 重试 + 熔断。
//   - 熔断：每次尝试前 allowRequest，失败/成功驱动状态机；开路时直接返回 CIRCUIT 错误。
//   - 重试：失败时按 Retries 重试，每次重试都受超时约束（用统一 ctx）。
//   - 超时：整体调用受 Timeout 约束（若设）。
func InvokeWithGovernance(ctx context.Context, key string, opts CallOptions, call CallFunc, out proto.Message) error {
	var cancel context.CancelFunc
	if opts.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}

	cb := opts.CircuitBreaker
	attempts := opts.Retries + 1
	if attempts < 1 {
		attempts = 1
	}

	var lastErr error
	performed := 0
	for i := 0; i < attempts; i++ {
		// 熔断前置
		if cb != nil && !cb.AllowRequest(key) {
			emitCircuit(key, cb)
			return errors.New("circuit open for " + key)
		}
		start := time.Now()
		performed++
		err := call(ctx, out)
		costMs := time.Since(start).Milliseconds()
		if err == nil {
			if cb != nil {
				cb.OnSuccess(key, costMs)
				emitCircuit(key, cb)
			}
			return nil
		}
		if cb != nil {
			cb.OnError(key, costMs)
			emitCircuit(key, cb)
		}
		lastErr = err
		// context 已取消/超时，不再重试
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if i < attempts-1 && opts.RetryInterval > 0 {
			select {
			case <-time.After(opts.RetryInterval):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	if lastErr == nil {
		lastErr = errors.New("invoke failed")
	}
	return fmt.Errorf("invoke failed after %d attempt(s): %w", performed, lastErr)
}
