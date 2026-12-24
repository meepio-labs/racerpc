package server

import (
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

// StreamSender Provider 端流式推送器，与 Java StreamSender 语义一致。
// Send 推 STREAM_DATA（body=裸 protobuf 字节，sequence 递增），Close 推 STREAM_CLOSE。
type StreamSender struct {
	conn        net.Conn
	streamID    int32
	requestID   int64
	consistency frame.ConsistencyLevel
	sequence    int32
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
	return writeConn(s.conn, f)
}

func (s *StreamSender) Close() error {
	f := &frame.Frame{
		FrameType:        frame.FrameStreamClose,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: s.consistency,
		StreamID:         s.streamID,
		RequestID:        s.requestID,
	}
	return writeConn(s.conn, f)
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
	return writeConn(s.conn, f)
}

func writeConn(conn net.Conn, f *frame.Frame) error {
	_, err := conn.Write(frame.Encode(f))
	return err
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
		sender := &StreamSender{conn: conn, streamID: f.StreamID, requestID: f.RequestID,
			consistency: f.ConsistencyLevel}
		sender.Error(err)
		return
	}
	s.mu.RLock()
	h, ok := s.streamHandlers[parsed.ServiceKey+"#"+parsed.MethodName]
	rl := s.rateLimiter
	s.mu.RUnlock()
	if _, code, message := s.authorize(f, parsed.ServiceKey, parsed.MethodName); code != "" {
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
	sender := &StreamSender{conn: conn, streamID: f.StreamID, requestID: f.RequestID,
		consistency: f.ConsistencyLevel}
	if err := h.Handle(parsed.ParamTypes, parsed.ParamBytes, sender); err != nil {
		sender.Error(err)
	}
}

type streamErr struct{ msg string }

func (e *streamErr) Error() string { return e.msg }
