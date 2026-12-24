package server

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// BidiStreamHandler 双向流（含 client-streaming）服务端处理接口。
// 业务在 Handle 内循环 recv.Recv() 收 client 推送，必要时用 sender.Send 回推。
//   - client-streaming：只 recv，最后用 sender 发单个响应；正常返回后框架自动 Close。
//   - bidi-streaming：recv + send 交替；也可以提前显式 sender.Close()。
type BidiStreamHandler interface {
	// NewClientMessage 提供 client→server 方向的消息工厂（用于反序列化 STREAM_DATA body）。
	NewClientMessage() proto.Message
	// Handle 业务循环。recv 收 client 推送，sender 回推。
	Handle(recv *BidiReceiver, sender *StreamSender) error
}

// BidiStreamHandlerWithContext 是上下文感知的 bidi/client-streaming 处理器。
// 实现该接口时 Provider 优先调用 HandleWithContext，ctx 携带 STREAM_OPEN 的 rpccontext。
type BidiStreamHandlerWithContext interface {
	HandleWithContext(ctx context.Context, recv *BidiReceiver, sender *StreamSender) error
}

// bidiStreamKey 以连接身份和流 ID 共同定位 bidi 会话。不同客户端都会从 1 分配
// streamId，只有加上连接维度才能避免串流和误取消。
type bidiStreamKey struct {
	conn     *connState
	streamID int32
}

// BidiReceiver 服务端接收 client 推送的消息。
type BidiReceiver struct {
	conn     net.Conn
	streamID int32
	newMsg   func() proto.Message
	recvCh   chan bidiEnvelope
	closed   chan struct{}
	once     sync.Once
	// maxQueuedBytes / queuedBytes 限制未读消息占用的内存：单帧正文可达 10 MiB，
	// 只限条数时一条流最多可缓存约 640 MiB。
	maxQueuedBytes int64
	queuedBytes    atomic.Int64
	// sender 用于入站队列溢出时回 STREAM_RST。由 runBidiStream 在投递任何
	// STREAM_DATA 之前赋值，读循环只读取，不需要额外同步。
	sender *StreamSender
	// failure 记录队列溢出等框架侧终止原因，Recv 在排空已缓存消息后返回它，
	// 业务据此停止读取而不是把溢出当成正常 CloseSend。
	failMu  sync.Mutex
	failure error
}

// bidiEnvelope 携带消息的线路字节数，Recv 取走时按同一口径归还字节预算。
type bidiEnvelope struct {
	msg  proto.Message
	size int64
}

// Recv 取一条 client 推送。client CloseSend（STREAM_CLOSE）后返回 nil, io.EOF。
func (r *BidiReceiver) Recv() (proto.Message, error) {
	select {
	case env := <-r.recvCh:
		r.queuedBytes.Add(-env.size)
		return env.msg, nil
	case <-r.closed:
		// The read loop queued all preceding DATA before receiving CloseSend.
		select {
		case env := <-r.recvCh:
			r.queuedBytes.Add(-env.size)
			return env.msg, nil
		default:
			if err := r.failureError(); err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
	}
}

// reserve 预占字节预算，超出上限时不改变计数。
func (r *BidiReceiver) reserve(n int64) bool {
	if r.queuedBytes.Add(n) > r.maxQueuedBytes {
		r.queuedBytes.Add(-n)
		return false
	}
	return true
}

// failureError 返回框架侧终止原因（如入站队列溢出）。nil 表示正常结束。
func (r *BidiReceiver) failureError() error {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	return r.failure
}

// fail 记录终止原因并关闭接收侧，让阻塞中的 Recv 尽快返回。
func (r *BidiReceiver) fail(err error) {
	r.failMu.Lock()
	if r.failure == nil {
		r.failure = err
	}
	r.failMu.Unlock()
	r.once.Do(func() { close(r.closed) })
}

// RegisterBidiStream 注册 bidi/client-streaming 服务。
func (s *Server) RegisterBidiStream(serviceKey, methodName string, h BidiStreamHandler) {
	s.mu.Lock()
	s.bidiHandlers[serviceKey+"#"+methodName] = h
	s.mu.Unlock()
}

// runBidiStream 注册 bidi 接收会话后异步执行业务 handler。注册必须留在 read loop 线程，
// 这样紧随 STREAM_OPEN 到达的 STREAM_DATA 不会因为会话尚未建立而丢失。
func (s *Server) runBidiStream(conn net.Conn, cs *connState, f *frame.Frame,
	parsed *wire.ParsedRequest, h BidiStreamHandler, principal string, releaseStream func()) {
	s.mu.RLock()
	queueSize := s.bidiRecvQueue
	bufferBytes := s.bidiRecvBufferBytes
	s.mu.RUnlock()
	recv := &BidiReceiver{
		conn:           conn,
		streamID:       f.StreamID,
		newMsg:         h.NewClientMessage,
		recvCh:         make(chan bidiEnvelope, queueSize),
		closed:         make(chan struct{}),
		maxQueuedBytes: bufferBytes,
	}
	key := bidiStreamKey{conn: cs, streamID: f.StreamID}
	// 注册 stream ctx 供后续 STREAM_DATA 投递。重复 streamId 属于客户端协议错误，
	// 不能覆盖已有会话。
	s.mu.Lock()
	if s.bidiStreams == nil {
		s.bidiStreams = map[bidiStreamKey]*BidiReceiver{}
	}
	_, duplicate := s.bidiStreams[key]
	if !duplicate {
		s.bidiStreams[key] = recv
	}
	s.mu.Unlock()
	if duplicate {
		s.traceStreamRejected(f, parsed.ServiceKey, parsed.MethodName, "BAD_REQUEST",
			"duplicate bidi stream id")
		_ = s.newStreamSender(conn, cs, f).Error(
			errors.New("BAD_REQUEST: duplicate bidi stream id"))
		releaseStream()
		return
	}

	// 一条流一个 Span：STREAM_OPEN 时开启，CLOSE/RST/取消/断连/panic 时结束。
	span, traceID, spanID := s.startStreamSpan(f, parsed.ServiceKey, parsed.MethodName)
	sender := s.newStreamSender(conn, cs, f)
	recv.sender = sender
	// 与 server-streaming 一致登记会话：客户端 STREAM_RST 能取消 ctx 并让 sender
	// 停止推送，避免业务 handler 在 Recv 或推送循环里长期占用 inflight。
	handlerCtx, cancel := context.WithCancel(
		rpccontext.WithTrace(s.callContext(f, parsed.ServiceKey, parsed.MethodName, principal), traceID, spanID))
	session := &streamSession{cancel: cancel}
	session.onCancel = func() {
		recv.fail(ErrStreamCancelled)
		s.removeBidiStream(key, recv)
	}
	sender.session = session
	cs.registerStream(f.StreamID, session)
	// bidi handler 可能阻塞（循环 Recv），放独立 goroutine，不阻塞 serve 帧分发
	// 清理在 goroutine 结束时执行，保证 Handle 期间 bidiStreams 可用
	go func() {
		var handlerErr error
		defer func() {
			// handler panic 不能拖垮进程，也不能让这条流的 Span 永远悬挂。
			if r := recover(); r != nil {
				s.log().Warn("rpc bidi handler panic", "requestId", f.RequestID,
					"service", parsed.ServiceKey, "method", parsed.MethodName, "panic", r)
				handlerErr = errors.New("UNKNOWN: bidi handler panic")
				_ = sender.Error(handlerErr)
			}
			endStreamSpan(span, sender, streamSpanFailure(handlerErr, sender))
			cs.unregisterStream(f.StreamID, session)
			cancel()
			s.removeBidiStream(key, recv)
			recv.once.Do(func() { close(recv.closed) })
			releaseStream()
		}()
		if ch, ok := h.(BidiStreamHandlerWithContext); ok {
			handlerErr = ch.HandleWithContext(handlerCtx, recv, sender)
		} else {
			handlerErr = h.Handle(recv, sender)
		}
		if sender.Cancelled() {
			return
		}
		if handlerErr != nil {
			_ = sender.Error(handlerErr)
		} else {
			_ = sender.Close()
		}
	}()
}

// deliverBidiData 由 serve 在收到 STREAM_DATA 时调用，投递到对应 recv ctx。
func (s *Server) deliverBidiData(cs *connState, f *frame.Frame) {
	key := bidiStreamKey{conn: cs, streamID: f.StreamID}
	s.mu.RLock()
	recv, ok := s.bidiStreams[key]
	s.mu.RUnlock()
	if !ok || recv.newMsg == nil {
		return
	}
	msg := recv.newMsg()
	if err := proto.Unmarshal(f.Body, msg); err != nil {
		return
	}
	size := int64(len(f.Body))
	if !recv.reserve(size) {
		// 条数没满但字节超限：同样只结束这一条流，读循环继续服务同连接其他请求。
		s.failBidiRecv(key, recv, errors.New("LIMIT: bidi receive buffer full"))
		return
	}
	select {
	case <-recv.closed:
		recv.queuedBytes.Add(-size)
		return
	default:
	}
	select {
	case recv.recvCh <- bidiEnvelope{msg: msg, size: size}:
	default:
		recv.queuedBytes.Add(-size)
		// 业务迟迟不 Recv 时不能阻塞读循环，否则同连接上的 unary、心跳和其他流
		// 都会被这一个慢流拖住。队列满即回 LIMIT 并终止该流。
		s.failBidiRecv(key, recv, errors.New("LIMIT: bidi receive queue full"))
	}
}

// failBidiRecv 结束一条流并把原因回给客户端。写 RST 放后台：
// 读循环不能等连接写锁，也不必等待写超时。
func (s *Server) failBidiRecv(key bidiStreamKey, recv *BidiReceiver, err error) {
	recv.fail(err)
	s.removeBidiStream(key, recv)
	go func() { _ = recv.sender.Error(err) }()
}

// closeBidiRecv 处理 client CloseSend（STREAM_CLOSE），关闭 recv 让 Recv 返回 EOF。
func (s *Server) closeBidiRecv(cs *connState, f *frame.Frame) {
	key := bidiStreamKey{conn: cs, streamID: f.StreamID}
	s.mu.RLock()
	recv, ok := s.bidiStreams[key]
	s.mu.RUnlock()
	if !ok {
		return
	}
	recv.once.Do(func() { close(recv.closed) })
}

// removeBidiStream 只删除仍然指向同一个接收方的会话，避免旧流清理误删新流。
func (s *Server) removeBidiStream(key bidiStreamKey, recv *BidiReceiver) {
	s.mu.Lock()
	if s.bidiStreams[key] == recv {
		delete(s.bidiStreams, key)
	}
	s.mu.Unlock()
}
