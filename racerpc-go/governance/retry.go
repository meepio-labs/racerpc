package governance

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/errcode"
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
	// Idempotent 只有显式标记为 true 才允许重试，避免非幂等写操作被重复执行。
	Idempotent bool
	// RetryOn 可重试错误码；nil 或空切片使用 NETWORK、TIMEOUT。
	RetryOn []string
	// RecordOn 计入熔断错误率的最终错误码；nil 或空切片使用 NETWORK、TIMEOUT。
	RecordOn []string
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

type rpcCodeError interface {
	RpcCode() string
}

func defaultCodes(values []string) map[string]bool {
	if len(values) == 0 {
		values = []string{errcode.NETWORK, errcode.TIMEOUT}
	}
	result := make(map[string]bool, len(values))
	for _, code := range values {
		result[errcode.Normalize(code)] = true
	}
	return result
}

func errorCode(err error) string {
	if err == nil {
		return ""
	}
	var coded rpcCodeError
	if errors.As(err, &coded) {
		return errcode.Normalize(coded.RpcCode())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errcode.TIMEOUT
	}
	return errcode.UNKNOWN
}

func finishCircuit(key string, cb *SlidingWindowCircuitBreaker, cost time.Duration, err error) {
	if cb == nil {
		return
	}
	if err == nil {
		cb.OnSuccess(key, cost.Milliseconds())
	} else {
		cb.OnError(key, cost.Milliseconds())
	}
	emitCircuit(key, cb)
}

func ignoreCircuit(key string, cb *SlidingWindowCircuitBreaker) {
	if cb == nil {
		return
	}
	cb.OnIgnored(key)
	emitCircuit(key, cb)
}

// InvokeWithGovernance 在底层调用外包超时 + 重试 + 熔断。
//   - 熔断：每次逻辑调用准入一次，结束后至多记录一个样本；开路时直接短路。
//   - 重试：仅幂等调用且错误码在 RetryOn 中时重试，每次尝试共用同一超时预算。
//   - 超时：整体调用受 Timeout 约束（若设）。
func InvokeWithGovernance(ctx context.Context, key string, opts CallOptions, call CallFunc, out proto.Message) error {
	var cancel context.CancelFunc
	if opts.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("invoke failed after 0 attempt(s): %w", ctxErr)
	}

	cb := opts.CircuitBreaker
	attempts := opts.Retries + 1
	if attempts < 1 || !opts.Idempotent {
		attempts = 1
	}
	retryOn := defaultCodes(opts.RetryOn)
	recordOn := defaultCodes(opts.RecordOn)

	if cb != nil && !cb.AllowRequest(key) {
		emitCircuit(key, cb)
		return errors.New("circuit open for " + key)
	}

	logicalStart := time.Now()
	var lastErr error
	performed := 0
	for i := 0; i < attempts; i++ {
		performed++
		err := call(ctx, out)
		if err == nil {
			finishCircuit(key, cb, time.Since(logicalStart), nil)
			return nil
		}
		lastErr = err
		if ctx.Err() != nil || i == attempts-1 || !retryOn[errorCode(err)] {
			break
		}
		if opts.RetryInterval > 0 {
			wait := opts.RetryInterval
			if deadline, ok := ctx.Deadline(); ok {
				if remaining := time.Until(deadline); remaining < wait {
					wait = remaining
				}
			}
			if wait > 0 {
				select {
				case <-time.After(wait):
				case <-ctx.Done():
					lastErr = ctx.Err()
				}
			}
		}
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			lastErr = context.DeadlineExceeded
			break
		}
		if ctx.Err() != nil {
			break
		}
	}
	if lastErr == nil {
		lastErr = errors.New("invoke failed")
	}
	if recordOn[errorCode(lastErr)] {
		finishCircuit(key, cb, time.Since(logicalStart), lastErr)
	} else {
		ignoreCircuit(key, cb)
	}
	return fmt.Errorf("invoke failed after %d attempt(s): %w", performed, lastErr)
}
