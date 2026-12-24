package governance

import (
	"sync"
	"time"
)

// CircuitState 熔断状态机三态，与 Java CircuitState 一致。
type CircuitState int

const (
	StateClosed   CircuitState = iota // 正常放行
	StateOpen                         // 拒绝请求，等冷却
	StateHalfOpen                     // 探测中
)

// SlidingWindowCircuitBreaker 滑动窗口熔断器，与 Java SlidingWindowCircuitBreaker 语义一致。
// 统计窗口内错误率，超阈值进 OPEN；冷却后进 HALF_OPEN 放行探测，探测成功恢复 CLOSED，失败重回 OPEN。
type SlidingWindowCircuitBreaker struct {
	errorRateThreshold float64       // 错误率阈值，如 0.5
	windowSize         time.Duration // 统计窗口
	cooldown           time.Duration // OPEN 后冷却
	minRequests        int           // 窗口内最少请求数才计算错误率

	states sync.Map // key -> *cbState
}

type cbState struct {
	mu          sync.Mutex
	state       CircuitState
	total       int
	errors      int
	windowStart time.Time
	openedAt    time.Time
}

// NewSlidingWindowCircuitBreaker 构造熔断器。
func NewSlidingWindowCircuitBreaker(errorRateThreshold float64, windowSize, cooldown time.Duration, minRequests int) *SlidingWindowCircuitBreaker {
	return &SlidingWindowCircuitBreaker{
		errorRateThreshold: errorRateThreshold,
		windowSize:         windowSize,
		cooldown:           cooldown,
		minRequests:        minRequests,
	}
}

// AllowRequest 是否放行。OPEN 且过冷却则转 HALF_OPEN 放行一个探测。
func (c *SlidingWindowCircuitBreaker) AllowRequest(key string) bool {
	s := c.stateOf(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case StateOpen:
		if time.Since(s.openedAt) >= c.cooldown {
			s.state = StateHalfOpen
			return true
		}
		return false
	case StateHalfOpen:
		return false // 探测请求在途，拒绝其他
	default:
		return true
	}
}

// OnSuccess 成功回调。HALF_OPEN 时恢复 CLOSED。
func (c *SlidingWindowCircuitBreaker) OnSuccess(key string, costMs int64) {
	s := c.stateOf(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == StateHalfOpen {
		s.state = StateClosed
		c.reset(s)
		return
	}
	c.record(s, true)
}

// OnError 失败回调。HALF_OPEN 时重回 OPEN；CLOSED 达阈值则开路。
func (c *SlidingWindowCircuitBreaker) OnError(key string, costMs int64) {
	s := c.stateOf(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == StateHalfOpen {
		s.state = StateOpen
		s.openedAt = time.Now()
		return
	}
	c.record(s, false)
	if s.total >= c.minRequests && float64(s.errors)/float64(s.total) >= c.errorRateThreshold {
		s.state = StateOpen
		s.openedAt = time.Now()
	}
}

// OnIgnored 完成一次不纳入错误率样本的调用。HALF_OPEN 探测遇到这类错误时
// 回到 OPEN，但保留原 openedAt，使下一次调用可以继续探测；CLOSED 状态不记账。
func (c *SlidingWindowCircuitBreaker) OnIgnored(key string) {
	s := c.stateOf(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == StateHalfOpen {
		s.state = StateOpen
	}
}

func (c *SlidingWindowCircuitBreaker) record(s *cbState, success bool) {
	if time.Since(s.windowStart) >= c.windowSize {
		c.reset(s)
	}
	s.total++
	if !success {
		s.errors++
	}
}

func (c *SlidingWindowCircuitBreaker) reset(s *cbState) {
	s.total = 0
	s.errors = 0
	s.windowStart = time.Now()
}

// State 暴露当前状态（测试用）。
func (c *SlidingWindowCircuitBreaker) State(key string) CircuitState {
	s := c.stateOf(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

func (c *SlidingWindowCircuitBreaker) stateOf(key string) *cbState {
	v, _ := c.states.LoadOrStore(key, &cbState{
		state:       StateClosed,
		windowStart: time.Now(),
	})
	return v.(*cbState)
}
