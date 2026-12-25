// Package server 提供 Go 侧 unary RPC 服务端，与 Java native 协议栈互通。
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/metrics"
	"github.com/meepio-labs/racerpc/racerpc-go/racetrace"
	"github.com/meepio-labs/racerpc/racerpc-go/registry"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/rpclog"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// 链路追踪用的失败标记：准入拒绝和 handler 超时都没有业务 error 可用，
// 用固定错误让追踪后端按失败统计，并能和正常 handler 错误区分开。
var (
	errRequestRejected = errors.New("rpc request rejected before handler")
	errHandlerTimeout  = errors.New("rpc handler timeout")
)

// Handler 处理一个 unary 请求。args 为已解析的参数字节列表（每个对应 ParamTypes[i]），
// 返回业务响应消息（proto.Message）或 error。
type Handler func(paramTypes []string, paramBytes [][]byte) (proto.Message, error)

// HandlerWithContext 是 Handler 的上下文感知版本。ctx 中携带本次调用的
// rpccontext（traceId/spanId/grayTag/tenantId/metadata），可用
// rpccontext.From(ctx) 或 rpccontext.Metadata(ctx) 读取。
// 认证开启时，rpccontext.Caller 已被服务端覆盖为可信主体名。
type HandlerWithContext func(ctx context.Context, paramTypes []string, paramBytes [][]byte) (proto.Message, error)

// RateLimiter Provider 端限流接口，与 governance.TokenBucketRateLimiter 兼容。
// 限流命中时 Provider 直接回写 LIMIT 错误响应，不进入 handler。
type RateLimiter interface {
	TryAcquire(key string, permits int) bool
}

// RateLimitKeyResolver 生成 Provider 限流键。默认使用 serviceKey；返回空串时
// 也回退到 serviceKey。需要方法级规则时可返回 serviceKey + "#" + methodName。
type RateLimitKeyResolver func(serviceKey, methodName string) string

// defaultMaxInflight 默认 inflight 并发上限。背压端到端生效的前置（批次 6⑧）。
// <=0 表示不限；显式 SetMaxInflight 可覆盖。
const defaultMaxInflight = 1024

// defaultMaxConnections caps concurrently accepted client connections.
// <=0 disables the cap; SetMaxConnections overrides it before Start.
const defaultMaxConnections = 10000

// defaultHandlerTimeout 默认 server 侧 handler 超时，对齐 client DefaultCallTimeout。
var defaultHandlerTimeout = 10 * time.Second

// defaultWriteTimeout 单帧写超时。对端长时间不读时写操作会在该时长后失败并关闭连接，
// 避免一条慢流永久占住连接写锁和其他请求的回写。
const defaultWriteTimeout = 10 * time.Second

// defaultBidiRecvQueueSize 单个双向流入站队列默认上限，与 Java BidiStream 的 64 条对齐。
const defaultBidiRecvQueueSize = 64

// defaultBidiRecvBufferBytes 单条双向流未读消息的缓存字节上限，与 Java Provider 的 32 MiB 对齐。
// 只限制条数时，64 条 10 MiB 大帧可占约 640 MiB。
const defaultBidiRecvBufferBytes int64 = 32 << 20

// Server 监听 TCP，按 serviceKey#methodName 路由到注册的 Handler。
type Server struct {
	addr           string
	ln             net.Listener
	mu             sync.RWMutex
	handlers       map[string]Handler
	ctxHandlers    map[string]HandlerWithContext
	streamHandlers map[string]StreamHandler
	bidiHandlers   map[string]BidiStreamHandler
	bidiStreams    map[bidiStreamKey]*BidiReceiver
	// bidiRecvQueue 单个双向流入站队列上限（条）。业务不 Recv 时队列满即回 LIMIT，
	// 避免阻塞连接读循环或无限占用内存。
	bidiRecvQueue int
	// bidiRecvBufferBytes 单个双向流入站队列的缓存字节上限。
	bidiRecvBufferBytes int64
	rateLimiter         RateLimiter
	rateLimitKey        RateLimitKeyResolver
	// 背压：inflight 上限保护。maxInflight<=0 表示不限；inflightSem 为带缓冲 channel 作 semaphore。
	maxInflight int
	inflightSem chan struct{}
	inflightCnt int64
	// 服务/方法级并发上限（对齐 Java setServiceMaxInflight/setMethodMaxInflight）。
	// key 分别是 serviceKey 与 serviceKey#methodName；limit<=0 或未配置表示不限。
	limitMu         sync.Mutex
	serviceLimits   map[string]int
	methodLimits    map[string]int
	serviceInflight map[string]int
	methodInflight  map[string]int
	handlerTimeout  time.Duration
	// 单帧写超时，<=0 表示不限；连接建立时从 Server 复制到 connState。
	writeTimeout time.Duration
	// 优雅停机
	draining  bool
	drainCond *sync.Cond
	drainMu   sync.Mutex
	closed    bool
	logger    *slog.Logger
	// tracer 是链路追踪钩子，nil 表示不采集。provider 在每个 unary 请求上
	// 用上游 traceId 开启一个服务端 span，spanId 沿用请求里的值并写进 handler 上下文。
	tracer racetrace.Tracer
	// 活跃连接集合（供 DisconnectAll 测试/运维用：强制断开所有 client）
	conns map[net.Conn]*connState
	// 入站连接上限，0 表示不限。在 accept 时原子占位，避免并发超限。
	maxConnections int
	// 服务注册（可选）：Start 成功后注册，Shutdown 在摘流与排空之间注销。
	registry  registry.Registry
	instance  registry.InstanceInfo
	published bool
	tlsConfig *tls.Config
	// 调用方认证与授权（默认关闭）。
	authenticator Authenticator
	accessPolicy  AccessPolicy
	// 未配置认证时的启动兜底：requireAuth 打开时 Start 直接失败，默认只打告警。
	requireAuth        bool
	warnOnDisabledAuth bool
	// 出站正文压缩（默认关闭）。compressMinBytes<0 使用 frame.DefaultCompressMinBytes，0 表示所有非空 body 都可压缩。
	compress         frame.CompressType
	compressMinBytes int
}

// connState 每连接状态：writeMu 串行化所有 conn.Write（异步 handler 并发回写不交错帧字节）。
type connState struct {
	writeMu sync.Mutex
	// writeTimeout 单帧写超时，<=0 表示不限。写超时或写失败后连接会被关闭。
	writeTimeout time.Duration
	// streamMu 保护 streams：记录本连接上正在执行的流，供客户端 STREAM_RST
	// 和连接断开时定位并取消会话。
	streamMu sync.Mutex
	streams  map[int32]*streamSession
}

// New 在 addr 上创建服务端（未监听，调 Start 开始）。
func New(addr string) *Server {
	s := &Server{
		addr:                addr,
		handlers:            map[string]Handler{},
		ctxHandlers:         map[string]HandlerWithContext{},
		streamHandlers:      map[string]StreamHandler{},
		bidiHandlers:        map[string]BidiStreamHandler{},
		bidiStreams:         map[bidiStreamKey]*BidiReceiver{},
		handlerTimeout:      defaultHandlerTimeout,
		writeTimeout:        defaultWriteTimeout,
		bidiRecvQueue:       defaultBidiRecvQueueSize,
		bidiRecvBufferBytes: defaultBidiRecvBufferBytes,
		maxConnections:      defaultMaxConnections,
		warnOnDisabledAuth:  true,
	}
	s.drainCond = sync.NewCond(&s.drainMu)
	s.logger = rpclog.DefaultLogger()
	s.conns = map[net.Conn]*connState{}
	s.serviceLimits = map[string]int{}
	s.methodLimits = map[string]int{}
	s.serviceInflight = map[string]int{}
	s.methodInflight = map[string]int{}
	// 默认开启背压上限（批次 6⑧）：端到端背压生效的前置。
	s.SetMaxInflight(defaultMaxInflight)
	return s
}

// SetHandlerTimeout 设置 server 侧 handler 超时。超时 server 回 TIMEOUT 响应
// （对齐 Java RpcErrorCode.TIMEOUT 与 client CallCtx 语义），handler 协程仍会跑完
// （Go 无法强 kill goroutine），inflight 在 handler 真正结束时释放。<=0 表示不限。
// 必须在 Start 前调用。
func (s *Server) SetHandlerTimeout(d time.Duration) {
	s.mu.Lock()
	s.handlerTimeout = d
	s.mu.Unlock()
}

// SetWriteTimeout 设置单帧写超时，对之后建立的连接生效。对端长时间不读时，
// 写操作会在该时长后失败并关闭连接，半帧不会被继续复用。<=0 表示不限。
func (s *Server) SetWriteTimeout(d time.Duration) {
	s.mu.Lock()
	s.writeTimeout = d
	s.mu.Unlock()
}

// SetLogger 替换默认 stderr logger，Start 前后均可调用。
func (s *Server) SetLogger(l *slog.Logger) {
	s.mu.Lock()
	s.logger = l
	s.mu.Unlock()
}

// SetTracer 替换链路追踪钩子，nil 表示关闭采集。对之后到达的请求生效。
// 钩子在请求处理线程同步调用，实现里不要做阻塞 IO。
func (s *Server) SetTracer(tracer racetrace.Tracer) {
	s.mu.Lock()
	s.tracer = tracer
	s.mu.Unlock()
}

// startSpan 用当前配置的 tracer 开启服务端 span；未配置时返回 nil。
// 追踪实现自身的 panic 会被吞掉并降级为不采集，不影响业务请求。
func (s *Server) startSpan(name, traceID, spanID string) (span racetrace.Span) {
	s.mu.RLock()
	tracer := s.tracer
	s.mu.RUnlock()
	if tracer == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			s.log().Warn("tracer StartSpan panicked", "span", name, "panic", r)
			span = nil
		}
	}()
	return tracer.StartSpan(name, traceID, spanID)
}

// SetCompression 设置响应正文压缩。支持 frame.CompressNone 与 frame.CompressGzip，
// 必须在 Start 前调用。minBytes<0 使用 frame.DefaultCompressMinBytes，0 表示所有非空 body 都可压缩。
func (s *Server) SetCompression(compress frame.CompressType, minBytes int) {
	s.mu.Lock()
	s.compress = compress
	s.compressMinBytes = minBytes
	s.mu.Unlock()
}

func (s *Server) compressionSettings() (frame.CompressType, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.compress, s.compressMinBytes
}

// SetTLSConfig enables TLS for the native listener. A nil value keeps plaintext.
// Configure the certificate before Start; the server clones the supplied config.
func (s *Server) SetTLSConfig(config *tls.Config) {
	s.mu.Lock()
	if config == nil {
		s.tlsConfig = nil
	} else {
		s.tlsConfig = config.Clone()
	}
	s.mu.Unlock()
}

func (s *Server) log() *slog.Logger {
	s.mu.RLock()
	l := s.logger
	s.mu.RUnlock()
	return l
}

// SetMaxInflight 设置 Provider 端 inflight 并发上限（<=0 表示不限）。
// 必须在 Start 前调用。溢出时新请求回写 "LIMIT: server busy"。
func (s *Server) SetMaxInflight(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxInflight = n
	if n > 0 {
		s.inflightSem = make(chan struct{}, n)
	}
}

// SetBidiRecvQueueSize 设置单个双向流入站队列的消息条数上限，必须在 Start 前调用。
// 业务不 Recv 导致队列满时，该流以 "LIMIT: bidi receive queue full" 重置，
// 同连接上的 unary、心跳和其他流不受影响。默认 64，传 n<=0 会 panic。
func (s *Server) SetBidiRecvQueueSize(n int) {
	if n <= 0 {
		panic("bidi recv queue size requires a positive value")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bidiRecvQueue = n
}

// SetBidiRecvBufferBytes 设置单个双向流入站队列未读消息的缓存字节上限，必须在 Start 前调用。
// 条数没满但字节超限时，该流以 "LIMIT: bidi receive buffer full" 重置。默认 32 MiB，
// 传 n<=0 会 panic。
func (s *Server) SetBidiRecvBufferBytes(n int64) {
	if n <= 0 {
		panic("bidi recv buffer bytes requires a positive value")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bidiRecvBufferBytes = n
}

// SetServiceMaxInflight 设置服务级 unary 并发上限，与全局 SetMaxInflight 同时生效。
// 未配置方法级上限时按服务级配额判定，溢出回写 "LIMIT: server busy"。
func (s *Server) SetServiceMaxInflight(serviceKey string, n int) {
	if strings.TrimSpace(serviceKey) == "" {
		panic("service limit requires a service key")
	}
	if n <= 0 {
		panic("service limit requires a positive max-inflight")
	}
	s.limitMu.Lock()
	defer s.limitMu.Unlock()
	s.serviceLimits[serviceKey] = n
}

// SetMethodMaxInflight 设置单实例 unary 方法的并发上限，优先于服务级上限。
// 同一服务下的同名重载共享配额，溢出回写 "LIMIT: server busy"。
func (s *Server) SetMethodMaxInflight(serviceKey, methodName string, n int) {
	if strings.TrimSpace(serviceKey) == "" || strings.TrimSpace(methodName) == "" || strings.Contains(methodName, "#") {
		panic("method limit requires a service key and a method name without '#'")
	}
	if n <= 0 {
		panic("method limit requires a positive max-inflight")
	}
	s.limitMu.Lock()
	defer s.limitMu.Unlock()
	s.methodLimits[serviceKey+"#"+methodName] = n
}

// admitInflightLimits 占用方法级或服务级并发额度。返回值依次为归还额度的函数
// （未配置上限时为 nil）、命中的上限维度（"method"/"service"，未配置为 ""）、是否放行。
func (s *Server) admitInflightLimits(serviceKey, methodName string) (func(), string, bool) {
	s.limitMu.Lock()
	defer s.limitMu.Unlock()
	if key := serviceKey + "#" + methodName; s.methodLimits[key] > 0 {
		if s.methodInflight[key] >= s.methodLimits[key] {
			return nil, "method", false
		}
		s.methodInflight[key]++
		metrics.MethodInflight(serviceKey, methodName, s.methodInflight[key])
		return func() { s.releaseInflightLimit(key, true) }, "method", true
	}
	if s.serviceLimits[serviceKey] > 0 {
		if s.serviceInflight[serviceKey] >= s.serviceLimits[serviceKey] {
			return nil, "service", false
		}
		s.serviceInflight[serviceKey]++
		metrics.ServiceInflight(serviceKey, s.serviceInflight[serviceKey])
		return func() { s.releaseInflightLimit(serviceKey, false) }, "service", true
	}
	return nil, "", true
}

// releaseInflightLimit 归还服务/方法级额度，计数不会降到 0 以下。
func (s *Server) releaseInflightLimit(key string, method bool) {
	s.limitMu.Lock()
	defer s.limitMu.Unlock()
	counters := s.serviceInflight
	if method {
		counters = s.methodInflight
	}
	remaining := counters[key] - 1
	if remaining <= 0 {
		remaining = 0
		delete(counters, key)
	} else {
		counters[key] = remaining
	}
	if method {
		service, name := splitMethodKey(key)
		metrics.MethodInflight(service, name, remaining)
		return
	}
	metrics.ServiceInflight(key, remaining)
}

// splitMethodKey 拆分 admitInflightLimits 拼出的 serviceKey#methodName。
// serviceKey 自身可能含 '#'（group/interface:version 的约定不含），按最后一个 '#' 切分。
func splitMethodKey(key string) (string, string) {
	if i := strings.LastIndex(key, "#"); i >= 0 {
		return key[:i], key[i+1:]
	}
	return key, ""
}

// SetMaxConnections caps concurrently accepted client connections. Values <=0
// disable the cap. Must be called before Start.
func (s *Server) SetMaxConnections(n int) {
	s.mu.Lock()
	s.maxConnections = n
	s.mu.Unlock()
}

// InFlight 返回当前在途请求数（含 unary/stream/bidi）。
func (s *Server) InFlight() int64 {
	return atomic.LoadInt64(&s.inflightCnt)
}

// IsDraining 返回是否处于摘流状态（优雅停机中）。
func (s *Server) IsDraining() bool {
	s.drainMu.Lock()
	defer s.drainMu.Unlock()
	return s.draining
}

// Readiness 是一次就绪状态快照，字段与 Java 侧 Readiness 对齐。
type Readiness struct {
	// Ready 表示可以接新流量：listener 已绑定且未进入摘流。
	Ready bool
	// Listening 表示 listener 已绑定（Start 成功且尚未关闭）。
	Listening bool
	// Draining 表示正在优雅停机，新请求会被拒。
	Draining bool
	// Addr 是实际监听地址，端口 0 时是内核分配的端口。
	Addr string
	// InFlight 是当前在途请求数（含 unary/stream/bidi）。
	InFlight int64
}

// Reason 返回状态名：serving / draining / listener-not-bound。
// 可以直接作为健康检查的 detail 输出，便于区分“还在启动”和“正在摘流”。
func (r Readiness) Reason() string {
	switch {
	case r.Draining:
		return "draining"
	case !r.Listening:
		return "listener-not-bound"
	default:
		return "serving"
	}
}

// Readiness 返回当前就绪快照。探活与 K8s readinessProbe 应读这里，
// 不要在业务代码里自己拼 ln/closed 判断，避免和摘流状态脱节。
func (s *Server) Readiness() Readiness {
	s.mu.Lock()
	listening := s.ln != nil && !s.closed
	addr := s.addr
	if s.ln != nil {
		addr = s.ln.Addr().String()
	}
	s.mu.Unlock()
	draining := s.IsDraining()
	return Readiness{
		Ready:     listening && !draining,
		Listening: listening,
		Draining:  draining,
		Addr:      addr,
		InFlight:  s.InFlight(),
	}
}

// Ready 是 Readiness().Ready 的简写，供健康检查直接调用。
func (s *Server) Ready() bool {
	return s.Readiness().Ready
}

// markDraining 进入摘流状态：拒新请求。幂等。
func (s *Server) markDraining() {
	s.drainMu.Lock()
	s.draining = true
	s.drainMu.Unlock()
}

// acquireInflight 占一个 inflight 额度。draining 或超限时返回 false。
func (s *Server) acquireInflight() bool {
	if s.IsDraining() {
		return false
	}
	if s.inflightSem == nil {
		atomic.AddInt64(&s.inflightCnt, 1)
		return true
	}
	select {
	case s.inflightSem <- struct{}{}:
		atomic.AddInt64(&s.inflightCnt, 1)
		return true
	default:
		return false
	}
}

// releaseInflight 归还一个 inflight 额度，并在归零时唤醒 drainCond。
func (s *Server) releaseInflight() {
	atomic.AddInt64(&s.inflightCnt, -1)
	if s.inflightSem != nil {
		<-s.inflightSem
	}
	if atomic.LoadInt64(&s.inflightCnt) == 0 {
		s.drainMu.Lock()
		s.drainCond.Broadcast()
		s.drainMu.Unlock()
	}
}

// Shutdown 优雅停机：markDraining 拒新请求 → 注销实例 → 等 inFlight 归零或超时 → 关 listener。
// 先摘流再注销，能覆盖注册中心通知延迟期间仍在发进来的新请求。
// drainTimeout<=0 表示不等在途，立即关。返回是否在超时前归零。
func (s *Server) Shutdown(ctx context.Context) bool {
	s.markDraining()
	s.log().Info("rpc shutdown: draining started", "addr", s.addr, "inflight", s.InFlight())
	s.unregisterSelf()
	drained := s.waitInflight(ctx)
	s.mu.Lock()
	if s.ln != nil && !s.closed {
		s.ln.Close()
		s.closed = true
	}
	s.mu.Unlock()
	s.log().Info("rpc shutdown: done", "addr", s.addr, "drained", drained, "inflight", s.InFlight())
	return drained
}

// waitInflight 等待 inFlight 归零，超时返回 false。
func (s *Server) waitInflight(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	if !ok {
		// 无超时：直接等
		s.drainMu.Lock()
		for atomic.LoadInt64(&s.inflightCnt) > 0 {
			s.drainCond.Wait()
		}
		s.drainMu.Unlock()
		return true
	}
	// 带超时：轮询 + cond，50ms 检查一次 ctx
	for {
		if atomic.LoadInt64(&s.inflightCnt) <= 0 {
			return true
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		wait := remaining
		if wait > 50*time.Millisecond {
			wait = 50 * time.Millisecond
		}
		s.drainMu.Lock()
		if atomic.LoadInt64(&s.inflightCnt) > 0 {
			s.drainCond.Wait()
		}
		s.drainMu.Unlock()
		if ctx.Err() != nil {
			return atomic.LoadInt64(&s.inflightCnt) <= 0
		}
	}
}

// Register 注册 serviceKey#methodName 的处理器。
func (s *Server) Register(serviceKey, methodName string, h Handler) {
	s.mu.Lock()
	s.handlers[serviceKey+"#"+methodName] = h
	s.mu.Unlock()
}

// RegisterWithContext 注册带调用上下文的处理器。与 Register 注册同一 key 时
// 上下文版本优先。ctx 上的 deadline 与 handlerTimeout 一致（SetHandlerTimeout）。
func (s *Server) RegisterWithContext(serviceKey, methodName string, h HandlerWithContext) {
	s.mu.Lock()
	s.ctxHandlers[serviceKey+"#"+methodName] = h
	s.mu.Unlock()
}

// SetRateLimiter 设置 Provider 端限流器。nil 表示不限流。
// 默认按 serviceKey 限流；可通过 SetRateLimitKeyResolver 改为方法级或其他维度。
func (s *Server) SetRateLimiter(rl RateLimiter) {
	s.mu.Lock()
	s.rateLimiter = rl
	s.mu.Unlock()
}

// SetRateLimitKeyResolver 设置 Provider 限流键生成器。nil 或返回空串时使用 serviceKey。
func (s *Server) SetRateLimitKeyResolver(resolver RateLimitKeyResolver) {
	s.mu.Lock()
	s.rateLimitKey = resolver
	s.mu.Unlock()
}

// admitRateLimit 对 unary REQUEST 和 STREAM_OPEN 执行一次准入并上报判定。
// 未配置限流器时不产生 allow 指标，避免无规则服务出现虚假的放行计数。
func (s *Server) admitRateLimit(serviceKey, methodName string) bool {
	s.mu.RLock()
	rl := s.rateLimiter
	resolver := s.rateLimitKey
	s.mu.RUnlock()
	if rl == nil {
		return true
	}
	key := serviceKey
	if resolver != nil {
		if resolved := resolver(serviceKey, methodName); resolved != "" {
			key = resolved
		}
	}
	allowed := rl.TryAcquire(key, 1)
	result := "limit"
	if allowed {
		result = "allow"
	}
	metrics.RatelimitDecision(serviceKey, result)
	return allowed
}

// Publish 绑定注册中心与自身实例：Start 成功后注册，Shutdown 在摘流与排空之间注销。
// 必须在 Start 前调用。instance.Host 留空时取监听地址，监听通配地址时取本机网卡地址；
// instance.Port 为 0 时取实际监听端口，便于监听 :0 的容器环境。
func (s *Server) Publish(reg registry.Registry, instance registry.InstanceInfo) {
	s.mu.Lock()
	s.registry = reg
	s.instance = instance
	s.mu.Unlock()
}

// registerSelf 把自身实例写入注册中心。失败返回错误，由 Start 决定是否继续服务。
func (s *Server) registerSelf() error {
	s.mu.RLock()
	reg := s.registry
	instance := s.instance
	s.mu.RUnlock()
	if reg == nil {
		return nil
	}
	instance = s.advertised(instance)
	if err := reg.Register(instance, registry.DefaultRegisterOptions()); err != nil {
		s.log().Error("rpc register failed", "service", instance.ServiceKey,
			"addr", instance.Address(), "err", err)
		return err
	}
	s.mu.Lock()
	s.instance = instance
	s.published = true
	s.mu.Unlock()
	s.log().Info("rpc registered", "service", instance.ServiceKey, "addr", instance.Address())
	return nil
}

// unregisterSelf 注销自身实例。幂等：没有注册过或已注销时直接返回。
func (s *Server) unregisterSelf() {
	s.mu.Lock()
	reg := s.registry
	instance := s.instance
	published := s.published
	s.published = false
	s.mu.Unlock()
	if reg == nil || !published {
		return
	}
	if err := reg.Unregister(instance); err != nil {
		s.log().Warn("rpc unregister failed", "service", instance.ServiceKey,
			"addr", instance.Address(), "err", err)
		return
	}
	s.log().Info("rpc unregistered", "service", instance.ServiceKey, "addr", instance.Address())
}

// advertised 补齐注册实例的 host/port/transportType。
func (s *Server) advertised(instance registry.InstanceInfo) registry.InstanceInfo {
	host, port := instance.Host, instance.Port
	if host == "" || port == 0 {
		if boundHost, boundPort, err := net.SplitHostPort(s.Addr()); err == nil {
			if host == "" {
				host = boundHost
			}
			if port == 0 {
				if parsed, convErr := strconv.Atoi(boundPort); convErr == nil {
					port = parsed
				}
			}
		}
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		host = localAdvertiseHost()
	}
	if instance.TransportType == "" {
		instance.TransportType = "native"
	}
	instance.Host = host
	instance.Port = port
	return instance
}

// localAdvertiseHost 取本机第一个非回环 IPv4 地址，取不到时回落到 127.0.0.1。
func localAdvertiseHost() string {
	addrs, err := net.InterfaceAddrs()
	if err == nil {
		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok || ipNet.IP.IsLoopback() {
				continue
			}
			if v4 := ipNet.IP.To4(); v4 != nil {
				return v4.String()
			}
		}
	}
	return "127.0.0.1"
}

// Start 开始监听并接受连接。
func (s *Server) Start() error {
	if err := s.checkAuthentication(); err != nil {
		s.log().Error("rpc start rejected", "addr", s.addr, "err", err)
		return err
	}
	s.mu.RLock()
	compress := s.compress
	tlsConfig := s.tlsConfig
	s.mu.RUnlock()
	if err := frame.ValidateCompressType(compress); err != nil {
		return fmt.Errorf("invalid server compression: %w", err)
	}
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		s.log().Error("rpc listen failed", "addr", s.addr, "err", err)
		return err
	}
	if tlsConfig != nil {
		if len(tlsConfig.Certificates) == 0 && tlsConfig.GetCertificate == nil && tlsConfig.GetConfigForClient == nil {
			_ = ln.Close()
			return fmt.Errorf("rpc TLS listener needs a server certificate")
		}
		ln = tls.NewListener(ln, tlsConfig)
	}
	s.mu.Lock()
	s.ln = ln
	s.closed = false
	s.mu.Unlock()
	s.log().Info("rpc listening", "addr", s.Addr())
	// 先注册再接受连接：消费者发现该实例时，端口已经在监听。
	if err := s.registerSelf(); err != nil {
		_ = ln.Close()
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		return err
	}
	go s.acceptLoop()
	return nil
}

// Addr 返回实际监听地址（端口 0 时取内核分配的端口）。
func (s *Server) Addr() string {
	if s.ln == nil {
		return s.addr
	}
	return s.ln.Addr().String()
}

// Stop 停止监听。closed 置位后 Ready 立即变 false，避免摘流后探针仍报健康。
func (s *Server) Stop() {
	s.unregisterSelf()
	s.mu.Lock()
	ln := s.ln
	s.closed = true
	s.mu.Unlock()
	if ln != nil {
		ln.Close()
	}
}

// DisconnectAll 强制关闭所有活跃 client 连接，用于测试（模拟 server 进程消失触发 client 重连）
// 或运维强制断连。已关闭的连接安全跳过。
func (s *Server) DisconnectAll() {
	s.mu.Lock()
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (s *Server) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		cs, admitted := s.reserveConn(conn)
		if !admitted {
			s.log().Warn("rpc reject connection: max connections reached",
				"peer", conn.RemoteAddr().String(), "max", s.maxConnections)
			_ = conn.Close()
			continue
		}
		go s.serve(conn, cs)
	}
}

func (s *Server) reserveConn(conn net.Conn) (*connState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxConnections > 0 && len(s.conns) >= s.maxConnections {
		return nil, false
	}
	cs := &connState{writeTimeout: s.writeTimeout}
	s.conns[conn] = cs
	return cs, true
}

func (s *Server) serve(conn net.Conn, cs *connState) {
	defer conn.Close()
	defer func() {
		cs.cancelAllStreams()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
	}()
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := conn.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			for {
				f, consumed, derr := frame.Decode(buf)
				if derr == frame.ErrShortRead {
					break
				}
				if derr != nil {
					return // 协议错误，关连接
				}
				buf = buf[consumed:]
				switch {
				case f.FrameType == frame.FrameHeartbeatPing:
					s.writeFrame(conn, cs, frame.Heartbeat(frame.FrameHeartbeatPong, f.RequestID))
				case f.FrameType == frame.FrameHeartbeatPong:
					continue
				case f.FrameType == frame.FrameStreamOpen:
					s.dispatchStream(conn, cs, f)
				case f.FrameType == frame.FrameStreamRst:
					// 客户端取消/超时：取消会话 ctx 并让 sender 后续推送静默丢弃。
					// 业务 handler 返回后照常归还 inflight 与配额，不在这里释放，避免重复归还。
					if cs.cancelStream(f.StreamID) {
						s.log().Info("rpc server stream cancelled by client", "streamId", f.StreamID,
							"reason", f.Attachments["error"])
					}
				case f.FrameType == frame.FrameStreamData:
					s.deliverBidiData(cs, f)
				case f.FrameType == frame.FrameStreamClose:
					s.closeBidiRecv(cs, f)
				case f.FrameType == frame.FrameRequest:
					s.dispatchUnary(conn, cs, f)
				default:
					// 未知帧类型（新版本客户端引入）或方向不对的帧：帧已按长度切好，
					// 跳过并告警即可，不能因为一条不认识的帧关掉整条多路复用连接。
					s.log().Warn("ignoring unsupported RACE frame type",
						"addr", conn.RemoteAddr(), "frameType", byte(f.FrameType),
						"requestId", f.RequestID, "bodyLength", len(f.Body))
				}
			}
		}
		if err != nil {
			if err != io.EOF {
				s.log().Warn("rpc conn read error", "addr", conn.RemoteAddr(), "err", err)
			}
			return
		}
	}
}

// writeFrame 串行化 conn 写：异步 handler 并发回写时帧字节不交错。
func (s *Server) writeFrame(conn net.Conn, cs *connState, f *frame.Frame) {
	compress, minBytes := s.compressionSettings()
	frame.MaybeCompress(f, compress, minBytes)
	wire, err := frame.Encode(f)
	if err != nil {
		s.log().Error("encode RACE frame failed", "addr", conn.RemoteAddr(), "err", err)
		return
	}
	if err := cs.write(conn, wire); err != nil {
		s.log().Warn("rpc conn write failed", "addr", conn.RemoteAddr(), "err", err)
	}
}

// write 串行写一帧并应用写超时。写超时或写失败时关闭连接：已写出的半帧会让
// 对端帧边界错位，继续复用这条连接只会把错误扩散到后续请求。
func (cs *connState) write(conn net.Conn, wire []byte) error {
	cs.writeMu.Lock()
	defer cs.writeMu.Unlock()
	if cs.writeTimeout > 0 {
		_ = conn.SetWriteDeadline(time.Now().Add(cs.writeTimeout))
	}
	_, err := conn.Write(wire)
	if cs.writeTimeout > 0 {
		_ = conn.SetWriteDeadline(time.Time{})
	}
	if err != nil {
		_ = conn.Close()
	}
	return err
}

// encodeUnaryResponse 编码成功响应；失败时返回可传输的 SERIALIZE 错误正文。
func (s *Server) encodeUnaryResponse(value proto.Message, requestID int64) ([]byte, bool) {
	body, err := wire.BuildResponse(value)
	if err == nil && len(body) > frame.MaxBodyLength {
		err = fmt.Errorf("bodyLength %d exceeds limit %d", len(body), frame.MaxBodyLength)
	}
	if err == nil {
		return body, true
	}
	s.log().Warn("rpc response encode failed", "requestId", requestID, "error", err)
	errorBody, _ := wire.BuildErrorResponse(
		"SERIALIZE", "provider failed to encode response")
	return errorBody, false
}

// dispatchUnary 在 read loop 线程执行：摘流/背压/限流等快路径判断同步完成并回拒绝响应；
// 通过后起 goroutine 异步执行 handler（批次 6⑧），让同连接多请求并发、inflight 上限端到端生效。
func (s *Server) dispatchUnary(conn net.Conn, cs *connState, f *frame.Frame) {
	if f.FrameType != frame.FrameRequest {
		return
	}
	// 序列化校验：SDK 只实现 protobuf wire，按 protobuf 解析 HESSIAN2/JSON 字节
	// 会得到与真实原因无关的解析报错，因此在解析 body 之前直接回 SERIALIZE。
	if f.SerializeType != frame.SerializeProtobuf {
		s.rejectSerializer(conn, cs, f)
		return
	}
	// 摘流：快路径，不进 handler
	if s.IsDraining() {
		s.log().Warn("rpc reject: draining", "requestId", f.RequestID)
		body, _ := wire.BuildErrorResponse("NETWORK", "server draining")
		s.writeFrame(conn, cs, &frame.Frame{
			FrameType:        frame.FrameResponse,
			SerializeType:    frame.SerializeProtobuf,
			ConsistencyLevel: f.ConsistencyLevel,
			RequestID:        f.RequestID,
			Body:             body,
		})
		return
	}
	// 背压：快路径
	if !s.acquireInflight() {
		s.log().Warn("rpc reject: inflight full", "requestId", f.RequestID, "inflight", s.InFlight())
		body, _ := wire.BuildErrorResponse("LIMIT", "server busy")
		s.writeFrame(conn, cs, &frame.Frame{
			FrameType:        frame.FrameResponse,
			SerializeType:    frame.SerializeProtobuf,
			ConsistencyLevel: f.ConsistencyLevel,
			RequestID:        f.RequestID,
			Body:             body,
		})
		return
	}
	go s.handleAsync(conn, cs, f)
}

// dispatchStream 处理 STREAM_OPEN：序列化、摘流、全局在途等快路径在 read loop 同步判定。
// 流从 STREAM_OPEN 起占用一个全局 inflight 名额，直到业务 handler 结束才归还，
// 这样摘流排空和背压都能看到长连接流式请求的真实负载。
func (s *Server) dispatchStream(conn net.Conn, cs *connState, f *frame.Frame) {
	if f.SerializeType != frame.SerializeProtobuf {
		s.rejectStreamSerializer(conn, cs, f)
		return
	}
	if s.IsDraining() {
		s.log().Warn("rpc reject: draining", "requestId", f.RequestID, "streamId", f.StreamID)
		s.rejectStream(conn, cs, f, "NETWORK", "server draining")
		return
	}
	if !s.acquireInflight() {
		s.log().Warn("rpc reject: inflight full", "requestId", f.RequestID,
			"streamId", f.StreamID, "inflight", s.InFlight())
		s.rejectStream(conn, cs, f, "LIMIT", "server busy")
		return
	}
	s.startStream(conn, cs, f)
}

// rejectStream 用 STREAM_RST 回绝流式请求，错误串与 unary 的 code: message 保持一致。
func (s *Server) rejectStream(conn net.Conn, cs *connState, f *frame.Frame, code, message string) {
	sender := s.newStreamSender(conn, cs, f)
	_ = sender.Error(&streamErr{code + ": " + message})
}

// serializeTypeName 把线路上的序列化标识还原成与 Java 枚举同名的名字，用于错误信息。
func serializeTypeName(t frame.SerializeType) string {
	switch t {
	case frame.SerializeProtobuf:
		return "PROTOBUF"
	case frame.SerializeHessian2:
		return "HESSIAN2"
	case frame.SerializeJSON:
		return "JSON"
	}
	return "UNKNOWN(" + strconv.Itoa(int(t)) + ")"
}

// rejectSerializer 回绝无法解析的序列化请求：Go SDK 没有 HESSIAN2/JSON 实现，
// 直接回 SERIALIZE 比让 protobuf 解码失败更接近真实原因。
func (s *Server) rejectSerializer(conn net.Conn, cs *connState, f *frame.Frame) {
	s.log().Warn("rpc reject: unsupported serializeType",
		"requestId", f.RequestID, "serializeType", f.SerializeType)
	body, _ := wire.BuildErrorResponse("SERIALIZE",
		"provider does not accept "+serializeTypeName(f.SerializeType))
	s.writeFrame(conn, cs, &frame.Frame{
		FrameType:        frame.FrameResponse,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: f.ConsistencyLevel,
		RequestID:        f.RequestID,
		Body:             body,
	})
}

// rejectStreamSerializer 用 STREAM_RST 回绝无法解析的流式请求，错误串与 Java 侧对齐。
func (s *Server) rejectStreamSerializer(conn net.Conn, cs *connState, f *frame.Frame) {
	s.log().Warn("rpc reject: unsupported serializeType",
		"requestId", f.RequestID, "streamId", f.StreamID, "serializeType", f.SerializeType)
	errText := "SERIALIZE: provider does not accept " + serializeTypeName(f.SerializeType)
	s.writeFrame(conn, cs, &frame.Frame{
		FrameType:        frame.FrameStreamRst,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: f.ConsistencyLevel,
		StreamID:         f.StreamID,
		RequestID:        f.RequestID,
		Attachments:      frame.ResetAttachments("SERIALIZE", errText),
	})
}

// handleAsync 异步执行 unary handler：解析→限流→handler→写回。
// inflight 释放时机（批次 6⑧ 核验要点）：进入内层 handler goroutine 后，
// inflight 在 handler 真正结束（正常返回/panic/超时后跑完）时由内层 defer 释放——
// 这样慢 handler 超时后即便响应已回写，其占用的 inflight 仍可见，背压不会低估真实在途工作，
// 孤儿 goroutine 不会无上限累积。早退路径（解析失败/限流命中/无 handler）不进 goroutine，
// 由外层 defer 兜底释放。inflightReleased 标志 + handlerStarted 区分避免 double-release/误释放。
// handler 超时：select 等 handlerDone 或 timer，超时回 TIMEOUT，handler 协程仍跑完（Go 无法强 kill）。
// panic recover：handler panic 转 error，不影响连接存活。
func (s *Server) handleAsync(conn net.Conn, cs *connState, f *frame.Frame) {
	var inflightReleased int32 // 0=未释放,1=已释放；atomic 防 double-release
	handlerStarted := false    // 是否进入了内层 handler goroutine
	var releaseLimit func()    // 服务/方法级并发额度，nil 表示未配置上限
	result := "success"
	releaseInflightOnce := func() {
		if atomic.CompareAndSwapInt32(&inflightReleased, 0, 1) {
			if releaseLimit != nil {
				releaseLimit()
			}
			s.releaseInflight()
		}
	}
	// 链路追踪：service/method 解析出来后创建 span。正常路径由 handler goroutine
	// 在业务真正结束时结束；解析失败/认证拒绝/限流等早退路径由下面的 defer 结束。
	// spanTimedOut 用原子量，因为 handler goroutine 结束时主线程可能已判定超时。
	var span racetrace.Span
	var spanTimedOut atomic.Bool
	var endSpanOnce sync.Once
	endSpan := func(err error) {
		endSpanOnce.Do(func() {
			if span != nil {
				// Span.End 的 panic 不能把已完成的请求变成连接级故障。
				defer func() { _ = recover() }()
				span.End(err)
			}
		})
	}
	defer func() {
		// 兜底：仅早退路径（未进内层 goroutine）在此释放；
		// 进入内层 goroutine 的由内层 defer 释放，外层不重复释放。
		if !handlerStarted {
			releaseInflightOnce()
			if result == "success" {
				endSpan(nil)
			} else {
				endSpan(errRequestRejected)
			}
		}
	}()
	start := time.Now()
	release := metrics.ServerRequestStart()
	service := "unknown"
	method := "unknown"
	defer func() {
		metrics.ServerRequestDone(service, method, result, start)
		release()
		if r := recover(); r != nil {
			s.log().Warn("rpc handler panic", "requestId", f.RequestID, "panic", r)
		}
	}()

	s.mu.RLock()
	hto := s.handlerTimeout
	s.mu.RUnlock()

	parsed, err := wire.ParseRequest(f.Body)
	var respBody []byte
	if err != nil {
		result = "error"
		respBody, _ = wire.BuildErrorResponse("BAD_REQUEST", "parse request: "+err.Error())
		s.writeFrame(conn, cs, &frame.Frame{
			FrameType:        frame.FrameResponse,
			SerializeType:    frame.SerializeProtobuf,
			ConsistencyLevel: f.ConsistencyLevel,
			RequestID:        f.RequestID,
			Body:             respBody,
		})
		return
	}
	service = parsed.ServiceKey
	method = parsed.MethodName

	// 链路追踪：traceId/spanId 沿用上游注入值，缺失时本端生成后写进 handler 上下文，
	// handler 里发起的下游调用因此延续同一条链路。
	traceID := f.Attachments[rpccontext.TraceIDKey]
	if traceID == "" {
		traceID = racetrace.NewTraceID()
	}
	spanID := f.Attachments[rpccontext.SpanIDKey]
	if spanID == "" {
		spanID = racetrace.NewSpanID()
	}
	span = s.startSpan(service+"#"+method, traceID, spanID)

	// 认证/授权：在限流与 handler 之前完成，拒绝请求不占用业务槽位。
	principal, code, message := s.authorize(f, parsed.ServiceKey, parsed.MethodName)
	if code != "" {
		result = "error"
		s.log().Warn("rpc auth rejected", "service", parsed.ServiceKey, "method", parsed.MethodName,
			"requestId", f.RequestID, "code", code)
		body, _ := wire.BuildErrorResponse(code, message)
		// 先收尾再回写：客户端拿到拒绝响应时 span 必然已经关闭。
		endSpan(errRequestRejected)
		s.writeFrame(conn, cs, &frame.Frame{
			FrameType:        frame.FrameResponse,
			SerializeType:    frame.SerializeProtobuf,
			ConsistencyLevel: f.ConsistencyLevel,
			RequestID:        f.RequestID,
			Body:             body,
		})
		return
	}
	if principal != "" {
		s.log().Debug("rpc authenticated", "service", parsed.ServiceKey,
			"method", parsed.MethodName, "principal", principal)
	}

	// 服务/方法级并发隔离：慢方法只耗尽自己的配额，不挤占同进程其他方法。
	var scope string
	var admitted bool
	releaseLimit, scope, admitted = s.admitInflightLimits(parsed.ServiceKey, parsed.MethodName)
	if !admitted {
		result = "error"
		s.log().Warn("rpc reject: inflight limit full", "service", parsed.ServiceKey,
			"method", parsed.MethodName, "scope", scope, "requestId", f.RequestID)
		body, _ := wire.BuildErrorResponse("LIMIT", "server busy")
		endSpan(errRequestRejected)
		s.writeFrame(conn, cs, &frame.Frame{
			FrameType:        frame.FrameResponse,
			SerializeType:    frame.SerializeProtobuf,
			ConsistencyLevel: f.ConsistencyLevel,
			RequestID:        f.RequestID,
			Body:             body,
		})
		return
	}

	// 入站调用上下文：traceId/spanId/grayTag/tenantId + 其余 attachments。
	// 认证通过时 caller 已覆盖为可信主体名，handler 可直接引用。
	handlerCtx := s.callContext(f, parsed.ServiceKey, parsed.MethodName, principal)
	handlerCtx = rpccontext.WithTrace(handlerCtx, traceID, spanID)
	if hto > 0 {
		var cancel context.CancelFunc
		handlerCtx, cancel = context.WithTimeout(handlerCtx, hto)
		defer cancel()
	}

	// Provider 端限流：命中回写 LIMIT，不进入 handler
	s.mu.RLock()
	handlerKey := parsed.ServiceKey + "#" + parsed.MethodName
	h, hok := s.handlers[handlerKey]
	hctx, hctxOk := s.ctxHandlers[handlerKey]
	s.mu.RUnlock()
	if hctxOk {
		hok = true
	}
	if !s.admitRateLimit(parsed.ServiceKey, parsed.MethodName) {
		result = "error"
		body, _ := wire.BuildErrorResponse("LIMIT", "rate limited for "+parsed.ServiceKey)
		endSpan(errRequestRejected)
		s.writeFrame(conn, cs, &frame.Frame{
			FrameType:        frame.FrameResponse,
			SerializeType:    frame.SerializeProtobuf,
			ConsistencyLevel: f.ConsistencyLevel,
			RequestID:        f.RequestID,
			Body:             body,
		})
		return
	}
	if !hok {
		result = "error"
		body, _ := wire.BuildErrorResponse("BAD_REQUEST",
			fmt.Sprintf("no method %s on %s", parsed.MethodName, parsed.ServiceKey))
		endSpan(errRequestRejected)
		s.writeFrame(conn, cs, &frame.Frame{
			FrameType:        frame.FrameResponse,
			SerializeType:    frame.SerializeProtobuf,
			ConsistencyLevel: f.ConsistencyLevel,
			RequestID:        f.RequestID,
			Body:             body,
		})
		return
	}

	// 跑 handler，带超时。handlerDone 收正常响应；timer 超时回 TIMEOUT。
	// inflight 在内层 goroutine 真正结束时释放（含超时后 handler 仍跑完的情况）。
	type handlerResult struct {
		value proto.Message
		err   error
	}
	done := make(chan handlerResult, 1)
	handlerStarted = true
	go func() {
		defer releaseInflightOnce() // handler 真正结束（含 panic/超时后跑完）才释放 inflight
		var handlerErr error
		// 注册在 recover 之前，LIFO 顺序保证它最后执行，能读到 panic 写入的错误。
		defer func() {
			if handlerErr == nil && spanTimedOut.Load() {
				endSpan(errHandlerTimeout)
				return
			}
			endSpan(handlerErr)
		}()
		defer func() {
			if r := recover(); r != nil {
				handlerErr = fmt.Errorf("handler panic: %v", r)
				done <- handlerResult{nil, handlerErr}
			}
		}()
		var v proto.Message
		var e error
		if hctxOk {
			v, e = hctx(handlerCtx, parsed.ParamTypes, parsed.ParamBytes)
		} else {
			v, e = h(parsed.ParamTypes, parsed.ParamBytes)
		}
		handlerErr = e
		done <- handlerResult{v, e}
	}()

	var body []byte
	if hto > 0 {
		timer := time.NewTimer(hto)
		select {
		case r := <-done:
			timer.Stop()
			if r.err != nil {
				result = "error"
				body, _ = wire.BuildErrorResponse("UNKNOWN", r.err.Error())
			} else {
				var encoded bool
				body, encoded = s.encodeUnaryResponse(r.value, f.RequestID)
				if !encoded {
					result = "error"
				}
			}
		case <-timer.C:
			result = "error"
			// handler 仍在跑：span 由 goroutine 结束时收尾，并标记成超时失败。
			spanTimedOut.Store(true)
			s.log().Warn("rpc handler timeout", "service", service, "method", method,
				"requestId", f.RequestID, "timeout", hto)
			body, _ = wire.BuildErrorResponse("TIMEOUT",
				fmt.Sprintf("handler timeout after %s", hto))
		}
	} else {
		r := <-done
		if r.err != nil {
			result = "error"
			body, _ = wire.BuildErrorResponse("UNKNOWN", r.err.Error())
		} else {
			var encoded bool
			body, encoded = s.encodeUnaryResponse(r.value, f.RequestID)
			if !encoded {
				result = "error"
			}
		}
	}
	s.writeFrame(conn, cs, &frame.Frame{
		FrameType:        frame.FrameResponse,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: f.ConsistencyLevel,
		RequestID:        f.RequestID,
		Body:             body,
	})
}
