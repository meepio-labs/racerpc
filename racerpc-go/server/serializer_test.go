package server

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// Go SDK 只实现 protobuf wire。收到 HESSIAN2 时必须在解析正文之前回 SERIALIZE，
// 否则调用方看到的是 protobuf 解析失败，与真实原因完全无关。
func TestServerRejectsUnsupportedSerializer(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "echo",
		func(_ []string, _ [][]byte) (proto.Message, error) {
			t.Error("handler must not run for an unsupported serializer")
			return nil, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Stop()

	conn := dialTestConn(t, srv.Addr())
	defer conn.Close()

	req := &frame.Frame{
		FrameType:        frame.FrameRequest,
		SerializeType:    frame.SerializeHessian2,
		ConsistencyLevel: frame.ConsistencyAP,
		RequestID:        7,
		Body:             []byte("hessian-bytes"),
	}
	encoded, err := frame.Encode(req)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, err := conn.Write(encoded); err != nil {
		t.Fatalf("write: %v", err)
	}

	resp, err := readTestFrame(conn)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	parsed, err := wire.ParseResponse(resp.Body)
	if err != nil {
		t.Fatalf("parse response: %v", err)
	}
	if parsed.ErrorCode != "SERIALIZE" {
		t.Fatalf("error code = %q, want SERIALIZE", parsed.ErrorCode)
	}
	if !strings.Contains(parsed.ErrorMessage, "HESSIAN2") {
		t.Fatalf("error message %q should name the rejected serializer", parsed.ErrorMessage)
	}
}

// 流式入口同样要拒绝，只是回 STREAM_RST 而不是 RESPONSE。
func TestServerRejectsUnsupportedSerializerOnStream(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.RegisterStream("default/demo.EchoService:1.0.0", "stream",
		streamHandlerFunc(func(_ []string, _ [][]byte, _ *StreamSender) error {
			t.Error("stream handler must not run for an unsupported serializer")
			return nil
		}))
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Stop()

	conn := dialTestConn(t, srv.Addr())
	defer conn.Close()

	req := &frame.Frame{
		FrameType:        frame.FrameStreamOpen,
		SerializeType:    frame.SerializeJSON,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         11,
		RequestID:        12,
		Body:             []byte("{}"),
	}
	encoded, err := frame.Encode(req)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, err := conn.Write(encoded); err != nil {
		t.Fatalf("write: %v", err)
	}

	resp, err := readTestFrame(conn)
	if err != nil {
		t.Fatalf("read rst: %v", err)
	}
	if resp.FrameType != frame.FrameStreamRst {
		t.Fatalf("frame type = %d, want STREAM_RST", resp.FrameType)
	}
	if errText := resp.Attachments["error"]; !strings.Contains(errText, "SERIALIZE") ||
		!strings.Contains(errText, "JSON") {
		t.Fatalf("rst error = %q, want SERIALIZE naming JSON", errText)
	}
}

// streamHandlerFunc 让测试用函数字面量实现 StreamHandler。
type streamHandlerFunc func(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error

func (f streamHandlerFunc) Handle(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error {
	return f(paramTypes, paramBytes, sender)
}

func dialTestConn(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	return conn
}

func readTestFrame(conn net.Conn) (*frame.Frame, error) {
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := conn.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			f, _, derr := frame.Decode(buf)
			if derr == nil {
				return f, nil
			}
			if derr != frame.ErrShortRead {
				return nil, derr
			}
		}
		if err != nil {
			return nil, err
		}
	}
}
