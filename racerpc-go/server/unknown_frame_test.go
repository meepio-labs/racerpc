package server

import (
	"net"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// 滚动升级：客户端先发一帧服务端不认识的类型，服务端应跳过它并在同一连接上正常应答请求。
func TestServerSkipsUnknownFrameType(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "echo",
		func(_ []string, _ [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: "ok", From: "go-server"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}

	unknown, err := frame.Encode(&frame.Frame{FrameType: frame.FrameType(99), RequestID: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(unknown); err != nil {
		t.Fatal(err)
	}

	body, err := wire.BuildRequest("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "hi"}})
	if err != nil {
		t.Fatal(err)
	}
	requestWire, err := frame.Encode(&frame.Frame{
		FrameType:        frame.FrameRequest,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		RequestID:        42,
		Body:             body,
		Attachments: map[string]string{
			"serviceKey": "default/demo.EchoService:1.0.0",
			"methodName": "echo",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(requestWire); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		f, consumed, derr := frame.Decode(buf)
		if derr == frame.ErrShortRead {
			n, rerr := conn.Read(tmp)
			if rerr != nil {
				t.Fatalf("read response: %v", rerr)
			}
			buf = append(buf, tmp[:n]...)
			continue
		}
		if derr != nil {
			t.Fatalf("decode response: %v", derr)
		}
		buf = buf[consumed:]
		if f.FrameType != frame.FrameResponse {
			continue
		}
		if f.RequestID != 42 {
			t.Fatalf("response request id = %d, want 42", f.RequestID)
		}
		parsed, perr := wire.ParseResponse(f.Body)
		if perr != nil {
			t.Fatalf("parse response: %v", perr)
		}
		if parsed.HasError {
			t.Fatalf("server returned error: %s %s", parsed.ErrorCode, parsed.ErrorMessage)
		}
		return
	}
}
