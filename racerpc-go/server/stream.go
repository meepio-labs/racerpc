package server

import (
	"context"
	"net"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// StreamHandler 服务端流处理接口，与 Java StreamService 语义一致。
// 业务实现 Handle，通过 sender 推送多条结果，最后 sender.Close() 结束流。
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
type StreamSender struct {
	conn             net.Conn
	streamID         int32
	requestID        int64
	consistency      frame.ConsistencyLevel
	sequence         int32
	compress         frame.CompressType
	compressMinBytes int
}

func (s *StreamSender) Send(msg proto.Message) error {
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
	return writeConn(s.conn, f, s.compress, s.compressMinBytes)
}

func (s *StreamSender) Close() error {
	f := &frame.Frame{
		FrameType:        frame.FrameStreamClose,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: s.consistency,
		StreamID:         s.streamID,
		RequestID:        s.requestID,
	}
	return writeConn(s.conn, f, s.compress, s.compressMinBytes)
}

func (s *StreamSender) Error(err error) error {
	f := &frame.Frame{
		FrameType:        frame.FrameStreamRst,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: s.consistency,
		StreamID:         s.streamID,
		RequestID:        s.requestID,
		Attachments:      map[string]string{"error": err.Error()},
	}
	return writeConn(s.conn, f, s.compress, s.compressMinBytes)
}

func writeConn(conn net.Conn, f *frame.Frame, compress frame.CompressType, minBytes int) error {
	frame.MaybeCompress(f, compress, minBytes)
	wire, err := frame.Encode(f)
	if err != nil {
		return err
	}
	_, err = conn.Write(wire)
	return err
}

func (s *Server) newStreamSender(conn net.Conn, f *frame.Frame) *StreamSender {
	compress, minBytes := s.compressionSettings()
	return &StreamSender{
		conn:             conn,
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

// handleStream 处理 STREAM_OPEN 帧（与 Java handleStreamOpen 对齐）。
func (s *Server) handleStream(conn net.Conn, f *frame.Frame) {
	parsed, err := wire.ParseRequest(f.Body)
	if err != nil {
		sender := s.newStreamSender(conn, f)
		sender.Error(err)
		return
	}
	s.mu.RLock()
	h, ok := s.streamHandlers[parsed.ServiceKey+"#"+parsed.MethodName]
	rl := s.rateLimiter
	s.mu.RUnlock()
	principal, code, message := s.authorize(f, parsed.ServiceKey, parsed.MethodName)
	if code != "" {
		sender := s.newStreamSender(conn, f)
		sender.Error(&streamErr{code + ": " + message})
		return
	}
	if rl != nil && !rl.TryAcquire(parsed.ServiceKey, 1) {
		sender := s.newStreamSender(conn, f)
		sender.Error(&streamErr{"LIMIT: rate limited for " + parsed.ServiceKey})
		return
	}
	if !ok {
		sender := s.newStreamSender(conn, f)
		sender.Error(&streamErr{"BAD_REQUEST: no method " + parsed.MethodName + " on " + parsed.ServiceKey})
		return
	}
	sender := s.newStreamSender(conn, f)
	var err2 error
	if sh, ok := h.(StreamHandlerWithContext); ok {
		err2 = sh.HandleWithContext(s.callContext(f, parsed.ServiceKey, parsed.MethodName, principal),
			parsed.ParamTypes, parsed.ParamBytes, sender)
	} else {
		err2 = h.Handle(parsed.ParamTypes, parsed.ParamBytes, sender)
	}
	if err2 != nil {
		sender.Error(err2)
	}
}

type streamErr struct{ msg string }

func (e *streamErr) Error() string { return e.msg }
