package server

import (
	"context"
	"io"
	"net"
	"sync"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// BidiStreamHandler 双向流（含 client-streaming）服务端处理接口。
// 业务在 Handle 内循环 recv.Recv() 收 client 推送，必要时用 sender.Send 回推。
//   - client-streaming：只 recv，最后用 sender 发单个响应后 Close。
//   - bidi-streaming：recv + send 交替。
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

// BidiReceiver 服务端接收 client 推送的消息。
type BidiReceiver struct {
	conn     net.Conn
	streamID int32
	newMsg   func() proto.Message
	recvCh   chan proto.Message
	closed   chan struct{}
	once     sync.Once
}

// Recv 取一条 client 推送。client CloseSend（STREAM_CLOSE）后返回 nil, io.EOF。
func (r *BidiReceiver) Recv() (proto.Message, error) {
	select {
	case msg := <-r.recvCh:
		return msg, nil
	case <-r.closed:
		// The read loop queued all preceding DATA before receiving CloseSend.
		select {
		case msg := <-r.recvCh:
			return msg, nil
		default:
			return nil, io.EOF
		}
	}
}

// RegisterBidiStream 注册 bidi/client-streaming 服务。
func (s *Server) RegisterBidiStream(serviceKey, methodName string, h BidiStreamHandler) {
	s.mu.Lock()
	s.bidiHandlers[serviceKey+"#"+methodName] = h
	s.mu.Unlock()
}

// handleBidiStream 处理 STREAM_OPEN（bidi 路径）。注册 recv ctx，调业务 handler。
func (s *Server) handleBidiStream(conn net.Conn, f *frame.Frame) {
	parsed, err := wire.ParseRequest(f.Body)
	if err != nil {
		sender := &StreamSender{conn: conn, streamID: f.StreamID, requestID: f.RequestID,
			consistency: f.ConsistencyLevel}
		sender.Error(err)
		return
	}
	s.mu.RLock()
	h, ok := s.bidiHandlers[parsed.ServiceKey+"#"+parsed.MethodName]
	rl := s.rateLimiter
	s.mu.RUnlock()
	principal, code, message := s.authorize(f, parsed.ServiceKey, parsed.MethodName)
	if code != "" {
		sender := &StreamSender{conn: conn, streamID: f.StreamID, requestID: f.RequestID,
			consistency: f.ConsistencyLevel}
		sender.Error(&streamErr{code + ": " + message})
		return
	}
	if rl != nil && !rl.TryAcquire(parsed.ServiceKey, 1) {
		sender := &StreamSender{conn: conn, streamID: f.StreamID, requestID: f.RequestID,
			consistency: f.ConsistencyLevel}
		sender.Error(&streamErr{"LIMIT: rate limited for " + parsed.ServiceKey})
		return
	}
	if !ok {
		sender := &StreamSender{conn: conn, streamID: f.StreamID, requestID: f.RequestID,
			consistency: f.ConsistencyLevel}
		sender.Error(&streamErr{"BAD_REQUEST: no method " + parsed.MethodName + " on " + parsed.ServiceKey})
		return
	}

	recv := &BidiReceiver{
		conn:     conn,
		streamID: f.StreamID,
		newMsg:   h.NewClientMessage,
		recvCh:   make(chan proto.Message, 16),
		closed:   make(chan struct{}),
	}
	// 注册 stream ctx 供后续 STREAM_DATA 投递
	s.mu.Lock()
	if s.bidiStreams == nil {
		s.bidiStreams = map[int32]*BidiReceiver{}
	}
	s.bidiStreams[f.StreamID] = recv
	s.mu.Unlock()

	sender := &StreamSender{conn: conn, streamID: f.StreamID, requestID: f.RequestID,
		consistency: f.ConsistencyLevel}
	// bidi handler 可能阻塞（循环 Recv），放独立 goroutine，不阻塞 serve 帧分发
	// 清理在 goroutine 结束时执行，保证 Handle 期间 bidiStreams 可用
	handlerCtx := s.callContext(f, parsed.ServiceKey, parsed.MethodName, principal)
	go func() {
		defer func() {
			s.mu.Lock()
			delete(s.bidiStreams, f.StreamID)
			s.mu.Unlock()
			recv.once.Do(func() { close(recv.closed) })
		}()
		var err error
		if ch, ok := h.(BidiStreamHandlerWithContext); ok {
			err = ch.HandleWithContext(handlerCtx, recv, sender)
		} else {
			err = h.Handle(recv, sender)
		}
		if err != nil {
			sender.Error(err)
		}
	}()
}

// deliverBidiData 由 serve 在收到 STREAM_DATA 时调用，投递到对应 recv ctx。
func (s *Server) deliverBidiData(conn net.Conn, f *frame.Frame) {
	s.mu.RLock()
	recv, ok := s.bidiStreams[f.StreamID]
	s.mu.RUnlock()
	if !ok || recv.newMsg == nil {
		return
	}
	msg := recv.newMsg()
	if err := proto.Unmarshal(f.Body, msg); err != nil {
		return
	}
	select {
	case recv.recvCh <- msg:
	case <-recv.closed:
	}
}

// closeBidiRecv 处理 client CloseSend（STREAM_CLOSE），关闭 recv 让 Recv 返回 EOF。
func (s *Server) closeBidiRecv(f *frame.Frame) {
	s.mu.RLock()
	recv, ok := s.bidiStreams[f.StreamID]
	s.mu.RUnlock()
	if !ok {
		return
	}
	recv.once.Do(func() { close(recv.closed) })
}
