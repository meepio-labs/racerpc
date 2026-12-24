package server

import (
	"net"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"google.golang.org/protobuf/proto"
)

func TestServerRejectsConnectionsOverLimit(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxConnections(1)
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage(), From: "go"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	first, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	defer first.Close()
	var resp pb.EchoResp
	if err := first.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "first"}}, &resp); err != nil {
		t.Fatalf("first call: %v", err)
	}

	extra, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("dial extra: %v", err)
	}
	defer extra.Close()
	_ = extra.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1)
	if _, err := extra.Read(buf); err == nil {
		t.Fatalf("expected server to close connection over the limit")
	} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatalf("connection over the limit stayed open")
	}

	if err := first.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "still-alive"}}, &resp); err != nil {
		t.Fatalf("first connection stopped working: %v", err)
	}
}

func TestServerAdmitsConnectionAfterSlotIsReleased(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxConnections(1)
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage(), From: "go"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	first, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	// Dial 返回只代表客户端 TCP 建连完成，服务端 acceptLoop 可能还没登记这条连接。
	// 不等登记就关闭，会让下面"等待槽位释放"的循环在登记发生前就看到 0，
	// 随后第二条连接与迟到的第一条登记相撞而被 max-connections 拒绝。
	awaitConnCount(t, srv, 1)
	if err := first.Close(); err != nil {
		t.Fatalf("close first: %v", err)
	}

	awaitConnCount(t, srv, 0)

	second, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial second: %v", err)
	}
	defer second.Close()
	var resp pb.EchoResp
	if err := second.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "second"}}, &resp); err != nil {
		t.Fatalf("second call: %v", err)
	}
}

// awaitConnCount 等到服务端登记的连接数达到 want，超时即失败。
func awaitConnCount(t *testing.T, srv *Server, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		srv.mu.RLock()
		active := len(srv.conns)
		srv.mu.RUnlock()
		if active == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("connection count did not reach %d, active=%d", want, active)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
