// Package client 提供 Go 侧 unary RPC 客户端，与 Java native 协议栈互通。
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/metrics"
	"github.com/meepio-labs/racerpc/racerpc-go/racetrace"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/rpclog"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// 默认超时分级。对齐 Java RpcClient：连接建立 + 调用级（读）独立可配。
const (
	defaultDialTimeout = 3 * time.Second
	// defaultCallTimeout 仅作 Call（无 ctx）的兜底，避免无限阻塞；CallCtx 由 ctx 决定。
	defaultCallTimeout = 10 * time.Second
)

// Config 客户端配置：分级超时 + 日志 + 自动重连。
type Config struct {
	// HeartbeatInterval is the idle time before a probe. Zero defaults to 30s.
	HeartbeatInterval time.Duration
	// DisableHeartbeat turns off active probing regardless of HeartbeatInterval.
	DisableHeartbeat bool
	// HeartbeatTimeout bounds the write and matching PONG. Zero defaults to 5s.
	HeartbeatTimeout time.Duration
	// DialTimeout 建立 TCP 连接的超时。<=0 用默认 3s。
	DialTimeout time.Duration
	// WriteTimeout 单帧写超时，慢或停读的服务端不能无限阻塞调用线程。
	// 零值用默认 10s，负值关闭该保护。
	WriteTimeout time.Duration
	// DefaultCallTimeout Call（无 ctx）兜底超时。<=0 用默认 10s。
	DefaultCallTimeout time.Duration
	// Logger 结构化日志器。nil 使用写入 stderr 的 RaceRPC 默认 logger，
	// 默认级别 warn，可通过 RACERPC_LOG_LEVEL 调整。
	Logger *slog.Logger
	// AutoReconnect 保留用于源码兼容。直连客户端现在默认自动重连，新增代码应使用
	// DisableAutoReconnect 显式关闭。主动 Close 始终不会触发重连。
	//
	// Deprecated: automatic reconnect is enabled by default.
	AutoReconnect bool
	// DisableAutoReconnect 显式关闭连接意外断开后的指数退避重连。
	// heartbeat 探测或读写失败发现断链后，未关闭重连的客户端会在后台恢复连接。
	DisableAutoReconnect bool
	// ReconnectInitial 重连初始退避。<=0 用默认 100ms。
	ReconnectInitial time.Duration
	// ReconnectMax 重连退避上限。<=0 用默认 30s。
	ReconnectMax time.Duration
	// TLSConfig enables TLS for the native transport. A nil value keeps plaintext.
	// The configuration is cloned before use and reused for automatic reconnects.
	TLSConfig *tls.Config
	// Metadata 是随每次调用发送的 attachments，例如 authToken、caller、traceId。
	// serviceKey/methodName 由框架写入，不允许覆盖。
	Metadata map[string]string
	// Tracer 是链路追踪钩子，nil 表示不采集。框架在每个 unary 调用前后回调
	// StartSpan/End，并把 traceId/spanId 写入 attachments 透传给下游。
	// 钩子在调用线程同步执行，实现里不要做阻塞 IO。
	Tracer racetrace.Tracer
	// Compress 出站正文压缩算法，支持 frame.CompressNone（默认）与 frame.CompressGzip。
	Compress frame.CompressType
	// CompressMinBytes 正文字节数达到该阈值才压缩，<0 用默认 1024，0 表示所有非空 body 都可压缩。
	// 注意零值就是 0：只写 Config{Compress: frame.CompressGzip} 会压缩全部非空正文，
	// 想要默认阈值请显式传 frame.DefaultCompressMinBytes 或负数。
	CompressMinBytes int
	// StreamRecvQueueSize 单个双向流入站队列最多缓存的未消费消息条数。<=0 用默认 64。
	// 业务不调用 Recv 导致队列满时，该流以 LIMIT 结束并回 STREAM_RST，
	// 同连接上的其他请求不受影响。
	StreamRecvQueueSize int
	// StreamRecvBufferBytes 单个双向流入站队列最多缓存的字节数（按线路正文长度计）。<=0 用默认 32 MiB。
	// 条数没满但字节超限时同样以 LIMIT 结束该流并回 STREAM_RST，
	// 避免单帧可达 10 MiB 时一条流缓存几百 MiB。
	StreamRecvBufferBytes int64
}

// TimeoutError 调用级超时错误，Code() 对齐 Java RpcErrorCode.TIMEOUT。
type TimeoutError struct {
	deadline time.Duration
}

func (e *TimeoutError) Error() string   { return fmt.Sprintf("rpc timeout after %s", e.deadline) }
func (e *TimeoutError) Code() string    { return "TIMEOUT" }
func (e *TimeoutError) RpcCode() string { return e.Code() }

// RpcError carries the same code/message split used by the Java, Python, and
// Node.js clients. Failover uses the code to distinguish retryable transport
// failures from application errors.
type RpcError struct {
	Code    string
	Message string
	Cause   error
}

func (e *RpcError) Error() string   { return fmt.Sprintf("rpc error: %s: %s", e.Code, e.Message) }
func (e *RpcError) Unwrap() error   { return e.Cause }
func (e *RpcError) RpcCode() string { return e.Code }

// 默认重连参数。
const (
	defaultReconnectInitial = 100 * time.Millisecond
	defaultReconnectMax     = 30 * time.Second
	// defaultMaxPendingPerConnection 与 Java 对齐：单条连接上未完成的 unary 与流共享该上限。
	defaultMaxPendingPerConnection = 1024
	// defaultWriteTimeout 客户端单帧写超时，与服务端对齐：对端不读时不能无限占住写锁。
	defaultWriteTimeout = 10 * time.Second
	// defaultStreamRecvQueueSize 单个双向流入站队列上限，与 Java BidiStream 的 64 条对齐。
	// 业务不 Recv 时队列满即结束该流，避免阻塞连接读循环或无限占用内存。
	defaultStreamRecvQueueSize = 64
	// defaultStreamRecvBufferBytes 单个双向流入站队列的字节上限，与 Java BidiStream 默认 32 MiB 对齐。
	defaultStreamRecvBufferBytes int64 = 32 << 20
)

// Client 维护到单个服务端的 TCP 长连接，按 requestId 配对请求/响应，按 streamId 路由流帧。
type Client struct {
	addr              string
	conn              net.Conn
	connMu            sync.RWMutex // 保护 conn 字段的替换（重连时）
	mu                sync.Mutex
	writeMu           sync.Mutex // 序列化所有出站帧写，写超时只影响当前帧
	writeTimeoutNanos atomic.Int64
	nextID            uint64
	pending           map[int64]chan *frame.Frame
	pendingMu         sync.Mutex // 同时保护 maxPending
	maxPending        int
	streams           map[int32]*streamState
	streamMu          sync.RWMutex
	closed            atomic.Bool
	dialTimeout       time.Duration
	callTimeout       time.Duration
	logger            *slog.Logger
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
	// 自动重连
	autoReconnect    bool
	reconnectInitial time.Duration
	reconnectMax     time.Duration
	reconnecting     atomic.Bool
	reconnectStop    chan struct{}
	tlsConfig        *tls.Config
	metadata         map[string]string
	tracer           racetrace.Tracer
	compress         frame.CompressType
	compressMinBytes int
	streamRecvQueue  int
	// streamRecvBufferBytes 单个双向流入站队列的字节上限。
	// 用原子量保存：调用发流时只做一次 Load，不与 metadata 锁交叉。
	streamRecvBufferBytes atomic.Int64
}

// Dial 建立到 addr 的连接并启动读循环（默认超时）。
func Dial(addr string) (*Client, error) {
	return DialWithConfig(addr, Config{})
}

// DialWithConfig 按配置建立连接。dialTimeout 控制 TCP 建连；超时返回 NETWORK 错误。
func DialWithConfig(addr string, cfg Config) (*Client, error) {
	if err := frame.ValidateCompressType(cfg.Compress); err != nil {
		return nil, fmt.Errorf("invalid client compression: %w", err)
	}
	if cfg.HeartbeatInterval < 0 || cfg.HeartbeatTimeout < 0 {
		return nil, errors.New("heartbeat durations cannot be negative")
	}
	if cfg.DisableHeartbeat {
		cfg.HeartbeatInterval = 0
	} else if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 30 * time.Second
	}
	if cfg.HeartbeatTimeout == 0 {
		cfg.HeartbeatTimeout = 5 * time.Second
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	callTimeout := cfg.DefaultCallTimeout
	if callTimeout <= 0 {
		callTimeout = defaultCallTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = rpclog.DefaultLogger()
	}
	autoReconnect := !cfg.DisableAutoReconnect
	reconnectInitial := cfg.ReconnectInitial
	if reconnectInitial <= 0 {
		reconnectInitial = defaultReconnectInitial
	}
	reconnectMax := cfg.ReconnectMax
	if reconnectMax <= 0 {
		reconnectMax = defaultReconnectMax
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout == 0 {
		writeTimeout = defaultWriteTimeout
	}
	if writeTimeout < 0 {
		writeTimeout = 0
	}
	streamRecvQueue := cfg.StreamRecvQueueSize
	if streamRecvQueue <= 0 {
		streamRecvQueue = defaultStreamRecvQueueSize
	}
	streamRecvBufferBytes := cfg.StreamRecvBufferBytes
	if streamRecvBufferBytes <= 0 {
		streamRecvBufferBytes = defaultStreamRecvBufferBytes
	}
	tlsConfig := cloneTLSConfig(cfg.TLSConfig)
	conn, err := dialRPC(addr, dialTimeout, tlsConfig)
	if err != nil {
		logger.Warn("rpc dial failed", "addr", addr, "err", err, "dialTimeout", dialTimeout)
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	c := &Client{
		heartbeatInterval: cfg.HeartbeatInterval,
		heartbeatTimeout:  cfg.HeartbeatTimeout,
		addr:              addr,
		conn:              conn,
		pending:           map[int64]chan *frame.Frame{},
		maxPending:        defaultMaxPendingPerConnection,
		streams:           map[int32]*streamState{},
		dialTimeout:       dialTimeout,
		callTimeout:       callTimeout,
		logger:            logger,
		autoReconnect:     autoReconnect,
		reconnectInitial:  reconnectInitial,
		reconnectMax:      reconnectMax,
		reconnectStop:     make(chan struct{}),
		tlsConfig:         tlsConfig,
		metadata:          copyMetadata(cfg.Metadata),
		tracer:            cfg.Tracer,
		compress:          cfg.Compress,
		compressMinBytes:  cfg.CompressMinBytes,
		streamRecvQueue:   streamRecvQueue,
	}
	c.streamRecvBufferBytes.Store(streamRecvBufferBytes)
	c.writeTimeoutNanos.Store(int64(writeTimeout))
	logger.Info("rpc connected", "addr", addr)
	go c.readLoop(conn)
	return c, nil
}

// SetMetadata 替换随每次调用发送的 attachments（如 authToken/caller）。线程安全。
func (c *Client) SetMetadata(metadata map[string]string) {
	c.mu.Lock()
	c.metadata = copyMetadata(metadata)
	c.mu.Unlock()
}

// SetTracer 替换链路追踪钩子，nil 表示关闭采集。对之后发起的调用生效。
func (c *Client) SetTracer(tracer racetrace.Tracer) {
	c.mu.Lock()
	c.tracer = tracer
	c.mu.Unlock()
}

// Metadata 返回当前 attachments 的快照。
func (c *Client) Metadata() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return copyMetadata(c.metadata)
}

// attachments 合并静态 metadata、ctx 中的调用上下文与当前调用路由。
// 优先级从低到高：Config.Metadata < ctx 里的 rpccontext < 路由 key。
// 路由 key 始终由框架覆盖，调用方无法伪造。
func (c *Client) attachments(ctx context.Context, serviceKey, methodName string) map[string]string {
	merged := c.Metadata()
	for key, value := range rpccontext.Metadata(ctx) {
		merged[key] = value
	}
	merged[rpccontext.ServiceKeyKey] = serviceKey
	merged[rpccontext.MethodNameKey] = methodName
	return merged
}

// startTrace 为本次调用确定 traceId/spanId 并开启 span。
// traceId/spanId 优先沿用 ctx 里上游注入的值，缺失时本端生成，
// 与 Java TracingClusterInvoker 的语义一致。未配置 Tracer 时只透传 ID 不采集，
// 这样即便没有接入 APM，下游也能拿到一条完整可串联的 traceId。
func (c *Client) startTrace(ctx context.Context, serviceKey, methodName string) (traceIDOut, spanIDOut string, spanOut racetrace.Span) {
	inbound := rpccontext.Metadata(ctx)
	traceID := inbound[rpccontext.TraceIDKey]
	if traceID == "" {
		traceID = racetrace.NewTraceID()
	}
	spanID := inbound[rpccontext.SpanIDKey]
	if spanID == "" {
		spanID = racetrace.NewSpanID()
	}
	c.mu.Lock()
	tracer := c.tracer
	c.mu.Unlock()
	if tracer == nil {
		return traceID, spanID, nil
	}
	// 追踪实现自身的异常不能中断业务调用：回退成"只透传 ID、不采集"。
	defer func() {
		if r := recover(); r != nil {
			c.logWarn("tracer StartSpan panicked", "service", serviceKey, "method", methodName,
				"panic", r)
			spanOut = nil
		}
	}()
	return traceID, spanID, tracer.StartSpan(serviceKey+"#"+methodName, traceID, spanID)
}

func copyMetadata(metadata map[string]string) map[string]string {
	copy := make(map[string]string, len(metadata)+2)
	for key, value := range metadata {
		copy[key] = value
	}
	return copy
}

// SetLogger 替换日志器（测试用：注入 buf handler）。Start 后调用线程安全。
func (c *Client) SetLogger(l *slog.Logger) {
	c.mu.Lock()
	c.logger = l
	c.mu.Unlock()
}

// SetMaxPendingPerConnection 限制单条连接上未完成的 unary 与流数量，<=0 表示不限。
// 与 Java 的 setConnectionLimits(maxConnections, pendingPerConnection) 语义一致。
func (c *Client) SetMaxPendingPerConnection(n int) {
	c.pendingMu.Lock()
	c.maxPending = n
	c.pendingMu.Unlock()
}

// SetWriteTimeout 设置单帧写超时，<=0 关闭。默认 10s，与服务端 SetWriteTimeout 语义一致。
// 修改对之后开始的写生效，不影响正在等待写完成的调用。
func (c *Client) SetWriteTimeout(d time.Duration) {
	if d < 0 {
		d = 0
	}
	c.writeTimeoutNanos.Store(int64(d))
}

// SetStreamRecvBufferBytes 设置单个双向流入站队列的字节上限，必须为正数。
// 只影响之后创建的流；已存在的流沿用创建时的预算。
func (c *Client) SetStreamRecvBufferBytes(n int64) {
	if n <= 0 {
		panic("stream recv buffer bytes requires a positive value")
	}
	c.streamRecvBufferBytes.Store(n)
}

// StreamRecvBufferBytes 返回当前的双向流入站字节上限。
func (c *Client) StreamRecvBufferBytes() int64 {
	return c.streamRecvBufferBytes.Load()
}

func (c *Client) writeTimeout() time.Duration {
	return time.Duration(c.writeTimeoutNanos.Load())
}

// hasCapacityLocked 判断单连接是否还有在途名额。调用方必须持有 pendingMu，
// 锁顺序固定为 pendingMu -> streamMu，与流注册路径保持一致。
func (c *Client) hasCapacityLocked() bool {
	if c.maxPending <= 0 {
		return true
	}
	c.streamMu.RLock()
	streams := len(c.streams)
	c.streamMu.RUnlock()
	return len(c.pending)+streams < c.maxPending
}

// Close 关闭连接。主动 Close 不会触发自动重连。
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	// 通知重连循环（如有）停止
	select {
	case <-c.reconnectStop:
	default:
		close(c.reconnectStop)
	}
	c.connMu.Lock()
	conn := c.conn
	c.conn = nil
	c.connMu.Unlock()
	var err error
	if conn != nil {
		err = conn.Close()
	}
	c.failPending("connection closed")
	c.mu.Lock()
	l := c.logger
	c.mu.Unlock()
	if l != nil {
		l.Info("rpc closed", "addr", c.addr)
	}
	return err
}

// IsReconnecting 报告是否处于重连中（读连接已断、正在指数退避重试）。
func (c *Client) IsReconnecting() bool {
	return c.reconnecting.Load()
}

// Call 发起 unary 调用（兜底超时用 Config.DefaultCallTimeout）。等价于 CallCtx(ctx, ...)。
func (c *Client) Call(serviceKey, methodName string, args []proto.Message, out proto.Message) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.callTimeout)
	defer cancel()
	return c.CallCtx(ctx, serviceKey, methodName, args, out)
}

// CallCtx 发起带 ctx 的 unary 调用。ctx 超时/取消时返回 *TimeoutError（Code=TIMEOUT），
// 对齐 Java RpcErrorCode.TIMEOUT，使 consumer 端熔断/重试能区分超时与网络错误。
func (c *Client) CallCtx(ctx context.Context, serviceKey, methodName string, args []proto.Message, out proto.Message) (callErr error) {
	if c.closed.Load() {
		return errors.New("client closed")
	}
	start := time.Now()
	result := "success"
	defer func() {
		metrics.ClientRequestDone(serviceKey, methodName, result, start)
	}()
	traceID, spanID, span := c.startTrace(ctx, serviceKey, methodName)
	if span != nil {
		defer func() {
			// 同上：Span.End 的 panic 不能覆盖调用结果。
			defer func() { _ = recover() }()
			span.End(callErr)
		}()
	}
	body, err := wire.BuildRequest(serviceKey, methodName, args)
	if err != nil {
		result = "error"
		return err
	}
	id := int64(atomic.AddUint64(&c.nextID, 1))
	respCh := make(chan *frame.Frame, 1)
	c.pendingMu.Lock()
	if !c.hasCapacityLocked() {
		c.pendingMu.Unlock()
		result = "error"
		return &RpcError{Code: "LIMIT", Message: "client connection pending limit reached"}
	}
	c.pending[id] = respCh
	c.pendingMu.Unlock()
	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
	}()

	atts := c.attachments(ctx, serviceKey, methodName)
	atts[rpccontext.TraceIDKey] = traceID
	atts[rpccontext.SpanIDKey] = spanID
	req := &frame.Frame{
		FrameType:        frame.FrameRequest,
		Attachments:      atts,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		RequestID:        id,
		Body:             body,
	}
	c.connMu.RLock()
	conn := c.conn
	c.connMu.RUnlock()
	if conn == nil {
		// 重连中：写失败，调用方收到错误（重连成功后恢复）。
		result = "error"
		return &RpcError{Code: "NETWORK", Message: "connection unavailable: reconnecting"}
	}
	err = c.writeFrameBounded(conn, req, c.writeTimeout())
	if err != nil {
		result = "error"
		c.logWarn("rpc write failed", "service", serviceKey, "method", methodName, "err", err)
		return &RpcError{Code: "NETWORK", Message: "write request failed", Cause: err}
	}

	// 调用级超时：ctx 控制等待响应。超时返回 TimeoutError，并删除 pending（响应晚到时丢弃）。
	select {
	case resp, ok := <-respCh:
		if !ok {
			result = "error"
			return &RpcError{Code: "NETWORK", Message: "request cancelled: connection closed"}
		}
		parsed, err := wire.ParseResponse(resp.Body)
		if err != nil {
			result = "error"
			return &RpcError{Code: "PARSE", Message: "parse response failed", Cause: err}
		}
		if parsed.HasError {
			result = "error"
			return &RpcError{Code: parsed.ErrorCode, Message: parsed.ErrorMessage}
		}
		if out != nil && len(parsed.ValueBytes) > 0 {
			if err := proto.Unmarshal(parsed.ValueBytes, out); err != nil {
				result = "error"
				return &RpcError{Code: "PARSE", Message: "unmarshal response value failed", Cause: err}
			}
		}
		return nil
	case <-ctx.Done():
		result = "timeout"
		// 取出并关闭 pending channel，防止晚到的响应泄漏；readLoop 派发时若已删除则丢弃。
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
		elapsed := time.Since(start)
		c.logWarn("rpc call timeout", "service", serviceKey, "method", methodName,
			"requestId", id, "elapsed", elapsed)
		return &TimeoutError{deadline: elapsed}
	}
}

func (c *Client) logWarn(msg string, args ...any) {
	c.mu.Lock()
	l := c.logger
	c.mu.Unlock()
	if l != nil {
		l.Warn(msg, args...)
	}
}

// readLoop 读取当前连接。每个连接一个 readLoop；重连后重启。
func (c *Client) readLoop(conn net.Conn) {
	var nonce int64
	awaitingPong := false
	var deadline time.Time
	if c.heartbeatInterval > 0 {
		deadline = time.Now().Add(c.heartbeatInterval)
	}
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		if !deadline.IsZero() {
			if !time.Now().Before(deadline) {
				if awaitingPong {
					c.onConnLost(conn, false)
					return
				}
				nonce++
				awaitingPong = true
				deadline = time.Now().Add(c.heartbeatTimeout)
				// A frame is one net.Conn.Write. Bound even a blocked writer on this socket.
				if err := c.writeFrameBounded(conn, frame.Heartbeat(frame.FrameHeartbeatPing, nonce), c.heartbeatTimeout); err != nil {
					c.onConnLost(conn, false)
					return
				}
			}
			conn.SetReadDeadline(deadline)
		}
		n, err := conn.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			for {
				f, consumed, derr := frame.Decode(buf)
				if derr == frame.ErrShortRead {
					break
				}
				if derr != nil {
					// 协议错误（magic 不匹配等）：关闭连接
					c.logWarn("rpc protocol error, closing connection", "addr", c.addr, "err", derr)
					c.onConnLost(conn, true)
					return
				}
				buf = buf[consumed:]
				if awaitingPong && f.FrameType == frame.FrameHeartbeatPong && f.RequestID == nonce {
					awaitingPong = false
				}
				if c.heartbeatInterval > 0 && !awaitingPong {
					deadline = time.Now().Add(c.heartbeatInterval)
				}
				c.dispatch(f)
			}
		}
		if err != nil {
			if timeout, ok := err.(net.Error); ok && timeout.Timeout() && !deadline.IsZero() {
				continue
			}
			if err != io.EOF {
				c.logWarn("rpc read error, closing connection", "addr", c.addr, "err", err)
			}
			c.onConnLost(conn, false)
			return
		}
	}
}

// onConnLost 处理 readLoop 检测到的连接丢失。
// 关闭旧连接、置空 c.conn、失败所有在途请求，若开启自动重连则启动重连循环。
// protocolError=true 表示协议错误（仍走重连，重连后是全新连接，无脏状态）。
func (c *Client) onConnLost(staleConn net.Conn, protocolError bool) {
	c.connMu.Lock()
	// 仅当 c.conn 仍是我们这个旧连接时置空（避免覆盖重连已建的新连接）
	if c.conn != staleConn {
		c.connMu.Unlock()
		return
	}
	c.conn = nil
	c.connMu.Unlock()
	staleConn.Close()
	c.failPending("connection closed")
	if c.closed.Load() || !c.autoReconnect {
		return
	}
	go c.reconnectLoop()
}

// reconnectLoop 指数退避重连，直到成功或 Close。
func (c *Client) reconnectLoop() {
	if !c.reconnecting.CompareAndSwap(false, true) {
		return // 已有重连循环在跑
	}
	backoff := c.reconnectInitial
	for {
		if c.closed.Load() {
			c.reconnecting.Store(false)
			return
		}
		select {
		case <-c.reconnectStop:
			c.reconnecting.Store(false)
			return
		case <-time.After(backoff):
		}
		conn, err := dialRPC(c.addr, c.dialTimeout, c.tlsConfig)
		if err != nil {
			c.logWarn("rpc reconnect failed", "addr", c.addr, "err", err, "backoff", backoff)
			// 指数退避，封顶 reconnectMax
			backoff *= 2
			if backoff > c.reconnectMax {
				backoff = c.reconnectMax
			}
			continue
		}
		c.connMu.Lock()
		if c.closed.Load() {
			c.connMu.Unlock()
			conn.Close()
			c.reconnecting.Store(false)
			return
		}
		c.conn = conn
		c.connMu.Unlock()
		c.logWarn("rpc reconnected", "addr", c.addr)
		c.reconnecting.Store(false)
		go c.readLoop(conn)
		return
	}
}

func dialRPC(addr string, timeout time.Duration, tlsConfig *tls.Config) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: timeout}
	if tlsConfig == nil {
		return dialer.Dial("tcp", addr)
	}
	return tls.DialWithDialer(dialer, "tcp", addr, cloneTLSConfig(tlsConfig))
}

func cloneTLSConfig(config *tls.Config) *tls.Config {
	if config == nil {
		return nil
	}
	return config.Clone()
}

func (c *Client) dispatch(f *frame.Frame) {
	switch f.FrameType {
	case frame.FrameResponse:
		c.pendingMu.Lock()
		ch, ok := c.pending[f.RequestID]
		if ok {
			select {
			case ch <- f:
			default:
			}
		}
		c.pendingMu.Unlock()
	case frame.FrameStreamData, frame.FrameStreamClose, frame.FrameStreamRst:
		c.deliverStreamFrame(f)
	default:
		// 未知帧类型：滚动升级期间新版本服务端可能引入新帧，Decode 已按头部长度切好帧，
		// 这里跳过并告警，连接继续服务后续请求。
		c.logWarn("ignoring unsupported RACE frame type",
			"frameType", byte(f.FrameType), "requestId", f.RequestID)
	}
}

func (c *Client) failPending(reason string) {
	c.pendingMu.Lock()
	for id, ch := range c.pending {
		close(ch)
		delete(c.pending, id)
	}
	c.pendingMu.Unlock()
	// 通知所有进行中的流：连接关闭
	c.streamMu.Lock()
	for _, sh := range c.streams {
		err := errors.New(reason)
		if sh.handler != nil {
			sh.handler.OnError(err)
		}
		sh.finish(err)
	}
	c.streams = map[int32]*streamState{}
	c.streamMu.Unlock()
}

func writeFrame(w io.Writer, f *frame.Frame) error {
	return writeFrameWith(w, f, frame.CompressNone, 0)
}

// writeFrameWith 按压缩策略写一帧：MaybeCompress 只打标记，具体压缩由 frame.Encode 完成。
func writeFrameWith(w io.Writer, f *frame.Frame, compress frame.CompressType, minBytes int) error {
	frame.MaybeCompress(f, compress, minBytes)
	wire, err := frame.Encode(f)
	if err != nil {
		return err
	}
	_, err = w.Write(wire)
	return err
}

// writeFrameBounded 在写锁内完成一次写入，并按 timeout 约束单帧写。
// 超时或写失败说明帧可能只发出一半，帧边界不可恢复，直接关闭连接，
// 由读循环走重连流程。编码失败不动 socket，连接仍可复用。
func (c *Client) writeFrameBounded(conn net.Conn, f *frame.Frame, timeout time.Duration) error {
	frame.MaybeCompress(f, c.compress, c.compressMinBytes)
	wire, err := frame.Encode(f)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if timeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			return err
		}
		defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	}
	if _, err := conn.Write(wire); err != nil {
		// 半帧已写出：关闭连接让读循环重连，避免后续帧在对端错位。
		_ = conn.Close()
		return err
	}
	return nil
}
