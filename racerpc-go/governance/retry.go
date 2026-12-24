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
	// FallbackOn 触发本地降级的错误码；nil 或空切片使用 CIRCUIT、TIMEOUT、NETWORK。
	FallbackOn []string
	// Fallback 在命中 FallbackOn 时执行，需把降级结果写入 out。
	// 返回 nil 表示降级成功；返回的错误原样交给调用方。
	// 降级结果必须与原始响应的 protobuf 类型一致，框架无法在运行时校验。
	Fallback func(ctx context.Context, key string, cause error, out proto.Message) error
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

// CircuitOpenError 表示熔断器拒绝了本次调用，RpcCode 固定为 CIRCUIT。
type CircuitOpenError struct {
	Key string
}

func (e *CircuitOpenError) Error() string {
	return "circuit open for " + e.Key
}

// RpcCode 让降级回调和 ErrorCode 能识别熔断开路。
func (e *CircuitOpenError) RpcCode() string {
	return errcode.CIRCUIT
}

func codeSet(values, defaults []string) map[string]bool {
	if len(values) == 0 {
		values = defaults
	}
	result := make(map[string]bool, len(values))
	for _, code := range values {
		result[errcode.Normalize(code)] = true
	}
	return result
}

func defaultCodes(values []string) map[string]bool {
	return codeSet(values, []string{errcode.NETWORK, errcode.TIMEOUT})
}

func fallbackCodes(values []string) map[string]bool {
	return codeSet(values, []string{errcode.CIRCUIT, errcode.TIMEOUT, errcode.NETWORK})
}

// ErrorCode 把错误归一化为跨语言 RPC 错误码，供重试与降级回调判断。
func ErrorCode(err error) string {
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
//   - 降级：最终错误码在 FallbackOn 中时执行 Fallback，熔断样本先于降级记录。
func InvokeWithGovernance(ctx context.Context, key string, opts CallOptions, call CallFunc, out proto.Message) error {
	var cancel context.CancelFunc
	if opts.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}

	cb := opts.CircuitBreaker
	attempts := opts.Retries + 1
	if attempts < 1 || !opts.Idempotent {
		attempts = 1
	}
	retryOn := defaultCodes(opts.RetryOn)
	recordOn := defaultCodes(opts.RecordOn)
	fallbackOn := fallbackCodes(opts.FallbackOn)
	recover := func(cause error) (bool, error) {
		if opts.Fallback == nil || !fallbackOn[ErrorCode(cause)] {
			return false, nil
		}
		reason := ErrorCode(cause)
		err := opts.Fallback(ctx, key, cause, out)
		outcome := "success"
		if err != nil {
			outcome = "failure"
		}
		metrics.FallbackDecision(key, reason, outcome)
		return true, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if recovered, fallbackErr := recover(ctxErr); recovered {
			return fallbackErr
		}
		return fmt.Errorf("invoke failed after 0 attempt(s): %w", ctxErr)
	}

	if cb != nil && !cb.AllowRequest(key) {
		emitCircuit(key, cb)
		open := &CircuitOpenError{Key: key}
		if recovered, fallbackErr := recover(open); recovered {
			return fallbackErr
		}
		return open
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
		if ctx.Err() != nil || i == attempts-1 || !retryOn[ErrorCode(err)] {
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
	if recordOn[ErrorCode(lastErr)] {
		finishCircuit(key, cb, time.Since(logicalStart), lastErr)
	} else {
		ignoreCircuit(key, cb)
	}
	if recovered, fallbackErr := recover(lastErr); recovered {
		return fallbackErr
	}
	return fmt.Errorf("invoke failed after %d attempt(s): %w", performed, lastErr)
}
