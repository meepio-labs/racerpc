package server

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// ErrStreamCancelled 表示客户端已用 STREAM_RST 取消本次流。sender 后续 Send/Close/Error
// 都返回该错误且不再写连接，业务可据此尽快退出。
var ErrStreamCancelled = errors.New("stream cancelled by client")

// ErrStreamClosed 表示流已经通过 Close 或 Error 结束，不能再推送数据。
var ErrStreamClosed = errors.New("stream already closed")

// streamSession 一条 server-streaming 调用的取消句柄。cancel 触发 ctx.Done，
// cancelled 让 sender 在写帧前快速短路（handler 不检查 ctx 时也能停止推送）。
type streamSession struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
	// onCancel 用于同步唤醒 bidi 接收方；server-streaming 会话留空。
	onCancel func()
}

func (cs *connState) registerStream(streamID int32, session *streamSession) {
	cs.streamMu.Lock()
	if cs.streams == nil {
		cs.streams = map[int32]*streamSession{}
	}
	cs.streams[streamID] = session
	cs.streamMu.Unlock()
}

func (cs *connState) unregisterStream(streamID int32, session *streamSession) {
	cs.streamMu.Lock()
	if cs.streams[streamID] == session {
		delete(cs.streams, streamID)
	}
	cs.streamMu.Unlock()
}

// cancelStream 在读循环收到客户端 STREAM_RST 时调用，返回是否命中本连接上正在执行的流。
func (cs *connState) cancelStream(streamID int32) bool {
	cs.streamMu.Lock()
	session := cs.streams[streamID]
	delete(cs.streams, streamID)
	cs.streamMu.Unlock()
	if session == nil {
		return false
	}
	session.cancelled.Store(true)
	session.cancel()
	if session.onCancel != nil {
		session.onCancel()
	}
	return true
}

// cancelAllStreams 在连接断开时取消本连接上仍在执行的流。先取出会话再释放锁，
// 避免 bidi 的唤醒回调与 read loop 清理互相等待。
func (cs *connState) cancelAllStreams() {
	cs.streamMu.Lock()
	sessions := make([]*streamSession, 0, len(cs.streams))
	for _, session := range cs.streams {
		sessions = append(sessions, session)
	}
	cs.streams = nil
	cs.streamMu.Unlock()

	for _, session := range sessions {
		session.cancelled.Store(true)
		session.cancel()
		if session.onCancel != nil {
			session.onCancel()
		}
	}
}

// StreamHandler 服务端流处理接口，与 Java StreamService 语义一致。
// 业务实现 Handle，通过 sender 推送多条结果。正常返回时框架自动结束流，
// 也可以提前调用 sender.Close()；返回错误时框架发送 STREAM_RST。
type StreamHandler interface {
	Handle(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error
}

// StreamHandlerWithContext 是上下文感知的流处理器。注册后 Provider 优先调用它，
// ctx 中携带本次 STREAM_OPEN 的 rpccontext（traceId/grayTag/tenantId/metadata）。
// 实现方通常内嵌一个普通 StreamHandler 并委托。
type StreamHandlerWithContext interface {
	HandleWithContext(ctx context.Context, paramTypes []string, paramBytes [][]byte, sender *StreamSender) error
}

// StreamSender Provider 端流式推送器，与 Java StreamSender 语义一致。
// Send 推 STREAM_DATA（body=裸 protobuf 字节，sequence 递增），Close 推 STREAM_CLOSE。
// Close 与 Error 只会生效一次，handler 正常返回后框架会补发尚未发送的 Close。
type StreamSender struct {
	conn             net.Conn
	cs               *connState
	session          *streamSession
	streamID         int32
	requestID        int64
	consistency      frame.ConsistencyLevel
	sequence         int32
	compress         frame.CompressType
	compressMinBytes int
	terminal         atomic.Bool
}

// Cancelled 报告客户端是否已取消本次流。
func (s *StreamSender) Cancelled() bool {
	return s.session != nil && s.session.cancelled.Load()
}

// DataFrames 返回已推送的 STREAM_DATA 帧数。只在 handler 返回后由框架调用，
// 与 Send 处于同一 goroutine，因此无需额外同步。
func (s *StreamSender) DataFrames() int32 {
	return s.sequence
}

func (s *StreamSender) Send(msg proto.Message) error {
	if s.Cancelled() {
		return ErrStreamCancelled
	}
	if s.terminal.Load() {
		return ErrStreamClosed
	}
	s.sequence++
	var body []byte
	if msg != nil {
		b, err := proto.Marshal(msg)
		if err != nil {
			return err
		}
		body = b
	}
	f := &frame.Frame{
		FrameType:        frame.FrameStreamData,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: s.consistency,
		StreamID:         s.streamID,
		RequestID:        s.requestID,
		Sequence:         s.sequence,
		Body:             body,
	}
	return writeConn(s.conn, s.cs, f, s.compress, s.compressMinBytes)
}

func (s *StreamSender) Close() error {
	if s.Cancelled() {
		return ErrStreamCancelled
	}
	if !s.terminal.CompareAndSwap(false, true) {
		return nil
	}
	f := &frame.Frame{
		FrameType:        frame.FrameStreamClose,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: s.consistency,
		StreamID:         s.streamID,
		RequestID:        s.requestID,
	}
	return writeConn(s.conn, s.cs, f, s.compress, s.compressMinBytes)
}

func (s *StreamSender) Error(err error) error {
	if s.Cancelled() {
		return ErrStreamCancelled
	}
	if !s.terminal.CompareAndSwap(false, true) {
		return nil
	}
	code, message := streamResetCode(err)
	return s.reset(code, message)
}

// reset 发送 STREAM_RST。附件经 frame.ResetAttachments 兜底，业务异常消息再长也不会
// 因编码失败而丢掉这条终止帧。
func (s *StreamSender) reset(code, message string) error {
	f := &frame.Frame{
		FrameType:        frame.FrameStreamRst,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: s.consistency,
		StreamID:         s.streamID,
		RequestID:        s.requestID,
		Attachments:      frame.ResetAttachments(code, message),
	}
	return writeConn(s.conn, s.cs, f, s.compress, s.compressMinBytes)
}

// streamResetCode 从业务错误里还原线路错误码。
//
// 框架内部拒绝路径（限流/认证/解析）沿用 "CODE: message" 文案，这里提取前缀作为
// errorCode，error 仍保留完整文案，兼容只读取 error 的旧客户端。
func streamResetCode(err error) (string, string) {
	message := "stream failed"
	if err != nil && err.Error() != "" {
		message = err.Error()
	}
	if code, ok := leadingResetCode(message); ok {
		return code, message
	}
	var tooLarge *frame.ErrFrameTooLarge
	if errors.As(err, &tooLarge) {
		return "SERIALIZE", message
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "TIMEOUT", message
	}
	return "UNKNOWN", message
}

func leadingResetCode(message string) (string, bool) {
	idx := strings.Index(message, ": ")
	if idx <= 0 || idx > 32 {
		return "", false
	}
	code := message[:idx]
	if code[0] < 'A' || code[0] > 'Z' {
		return "", false
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		if (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return "", false
		}
	}
	return code, true
}

// writeConn 与 writeFrame 共用 connState.write，保证流式推送、心跳 PONG 和 unary 响应
// 在同一连接上不会交织成半帧；写超时或写失败由 connState 统一关闭连接。
func writeConn(conn net.Conn, cs *connState, f *frame.Frame, compress frame.CompressType, minBytes int) error {
	frame.MaybeCompress(f, compress, minBytes)
	wire, err := frame.Encode(f)
	if err != nil {
		return err
	}
	if cs == nil {
		_, err = conn.Write(wire)
		return err
	}
	return cs.write(conn, wire)
}

func (s *Server) newStreamSender(conn net.Conn, cs *connState, f *frame.Frame) *StreamSender {
	compress, minBytes := s.compressionSettings()
	return &StreamSender{
		conn:             conn,
		cs:               cs,
		streamID:         f.StreamID,
		requestID:        f.RequestID,
		consistency:      f.ConsistencyLevel,
		compress:         compress,
		compressMinBytes: minBytes,
	}
}

// RegisterStream 注册 server-streaming 服务。
func (s *Server) RegisterStream(serviceKey, methodName string, h StreamHandler) {
	s.mu.Lock()
	s.streamHandlers[serviceKey+"#"+methodName] = h
	s.mu.Unlock()
}

// startStream 在 read loop 线程完成解析、认证和服务/方法准入，随后把业务 handler 放到
// 独立 goroutine，避免长流阻塞同连接的 PONG 与其他请求。早退路径只归还全局在途名额，
// 进入 goroutine 后由 releaseStream 统一归还服务/方法额度和全局在途。
func (s *Server) startStream(conn net.Conn, cs *connState, f *frame.Frame) {
	parsed, err := wire.ParseRequest(f.Body)
	if err != nil {
		s.traceStreamRejected(f, "", "", "BAD_REQUEST", "parse request: "+err.Error())
		s.rejectStream(conn, cs, f, "BAD_REQUEST", "parse request: "+err.Error())
		s.releaseInflight()
		return
	}
	key := parsed.ServiceKey + "#" + parsed.MethodName
	s.mu.RLock()
	bidiHandler, isBidi := s.bidiHandlers[key]
	streamHandler, isStream := s.streamHandlers[key]
	s.mu.RUnlock()

	principal, code, message := s.authorize(f, parsed.ServiceKey, parsed.MethodName)
	if code != "" {
		s.log().Warn("rpc auth rejected", "requestId", f.RequestID, "service", parsed.ServiceKey,
			"method", parsed.MethodName, "code", code)
		s.traceStreamRejected(f, parsed.ServiceKey, parsed.MethodName, code, message)
		s.rejectStream(conn, cs, f, code, message)
		s.releaseInflight()
		return
	}
	releaseLimit, scope, admitted := s.admitInflightLimits(parsed.ServiceKey, parsed.MethodName)
	if !admitted {
		s.log().Warn("rpc reject: inflight limit full", "requestId", f.RequestID,
			"service", parsed.ServiceKey, "method", parsed.MethodName,
			"scope", scope, "inflight", s.InFlight())
		s.traceStreamRejected(f, parsed.ServiceKey, parsed.MethodName, "LIMIT", "server busy")
		s.rejectStream(conn, cs, f, "LIMIT", "server busy")
		s.releaseInflight()
		return
	}
	if !s.admitRateLimit(parsed.ServiceKey, parsed.MethodName) {
		s.traceStreamRejected(f, parsed.ServiceKey, parsed.MethodName, "LIMIT",
			"rate limited for "+parsed.ServiceKey)
		s.rejectStream(conn, cs, f, "LIMIT", "rate limited for "+parsed.ServiceKey)
		if releaseLimit != nil {
			releaseLimit()
		}
		s.releaseInflight()
		return
	}
	if !isBidi && !isStream {
		s.traceStreamRejected(f, parsed.ServiceKey, parsed.MethodName, "BAD_REQUEST",
			"no method "+parsed.MethodName+" on "+parsed.ServiceKey)
		s.rejectStream(conn, cs, f, "BAD_REQUEST", "no method "+parsed.MethodName+" on "+parsed.ServiceKey)
		if releaseLimit != nil {
			releaseLimit()
		}
		s.releaseInflight()
		return
	}
	releaseStream := func() {
		if releaseLimit != nil {
			releaseLimit()
		}
		s.releaseInflight()
	}
	if isBidi {
		s.runBidiStream(conn, cs, f, parsed, bidiHandler, principal, releaseStream)
		return
	}
	s.runServerStream(conn, cs, f, parsed, streamHandler, principal, releaseStream)
}

// runServerStream 异步执行 server-streaming handler，流结束才归还 inflight 与配额。
func (s *Server) runServerStream(conn net.Conn, cs *connState, f *frame.Frame,
	parsed *wire.ParsedRequest, h StreamHandler, principal string, releaseStream func()) {
	// 一条流一个 Span：STREAM_OPEN 时开启，CLOSE/RST/取消/断连/panic 时结束。
	span, traceID, spanID := s.startStreamSpan(f, parsed.ServiceKey, parsed.MethodName)
	sender := s.newStreamSender(conn, cs, f)
	ctx, cancel := context.WithCancel(
		rpccontext.WithTrace(s.callContext(f, parsed.ServiceKey, parsed.MethodName, principal), traceID, spanID))
	session := &streamSession{cancel: cancel}
	sender.session = session
	// 先注册再起 goroutine：紧随 STREAM_OPEN 到达的 STREAM_RST 一定能命中。
	if cs != nil {
		cs.registerStream(f.StreamID, session)
	}
	go func() {
		defer releaseStream()
		defer cancel()
		if cs != nil {
			defer cs.unregisterStream(f.StreamID, session)
		}
		var handlerErr error
		// handler panic 不能拖垮进程，也不能让这条流的 Span 永远悬挂：
		// 转成错误回 RST，再按失败原因收尾 Span。
		defer func() {
			if r := recover(); r != nil {
				s.log().Warn("rpc stream handler panic", "requestId", f.RequestID,
					"service", parsed.ServiceKey, "method", parsed.MethodName, "panic", r)
				handlerErr = errors.New("UNKNOWN: stream handler panic")
				_ = sender.Error(handlerErr)
			}
			endStreamSpan(span, sender, streamSpanFailure(handlerErr, sender))
		}()
		if sh, ok := h.(StreamHandlerWithContext); ok {
			handlerErr = sh.HandleWithContext(ctx, parsed.ParamTypes, parsed.ParamBytes, sender)
		} else {
			handlerErr = h.Handle(parsed.ParamTypes, parsed.ParamBytes, sender)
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

type streamErr struct{ msg string }

func (e *streamErr) Error() string { return e.msg }
