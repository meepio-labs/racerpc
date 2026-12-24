package client

import (
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// 重连：server 强制断开所有连接后，直连客户端默认应自动重建连接，后续调用恢复。
func TestClientAutoReconnect(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			proto.Unmarshal(paramBytes[0], &req)
			return &pb.EchoResp{Message: req.GetMessage(), From: "reconnect"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	cli, err := DialWithConfig(srv.Addr(), Config{
		ReconnectInitial:   20 * time.Millisecond,
		ReconnectMax:       200 * time.Millisecond,
		DefaultCallTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	// 首次调用正常
	var resp pb.EchoResp
	if err := cli.Call("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if resp.GetFrom() != "reconnect" {
		t.Fatalf("unexpected from: %s", resp.GetFrom())
	}

	// 强制断开所有 client 连接（模拟 server 进程消失 / 网络中断）
	srv.DisconnectAll()
	// readLoop 感知断开后启动重连循环；server 仍在监听，重连应成功。
	// 轮询等待重连恢复：最多 3s
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		var r pb.EchoResp
		err := cli.Call("default/demo.EchoService:1.0.0", "echo",
			[]proto.Message{&pb.EchoReq{Message: "again"}}, &r)
		if err == nil && r.GetFrom() == "reconnect" {
			return // 重连成功，调用恢复
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("reconnect did not recover within 3s, lastErr=%v", lastErr)
}

// 显式关闭后，连接丢失只失败当前在途请求，不启动后台重连。
func TestClientAutoReconnectCanBeDisabled(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: "x"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	cli, err := DialWithConfig(srv.Addr(), Config{
		DisableAutoReconnect: true,
		ReconnectInitial:     20 * time.Millisecond,
		ReconnectMax:         100 * time.Millisecond,
		DefaultCallTimeout:   300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	var first pb.EchoResp
	if err := cli.Call("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "before"}}, &first); err != nil {
		t.Fatalf("first call: %v", err)
	}

	srv.DisconnectAll()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		var resp pb.EchoResp
		err := cli.Call("default/demo.EchoService:1.0.0", "echo",
			[]proto.Message{&pb.EchoReq{Message: "after"}}, &resp)
		if err != nil {
			if cli.IsReconnecting() {
				t.Fatal("disabled client unexpectedly started reconnecting")
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("connection loss was not observed after reconnect was disabled")
}

// 主动 Close 不应触发重连。
func TestClientCloseNoReconnect(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: "x"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	cli, err := DialWithConfig(srv.Addr(), Config{
		AutoReconnect:    true,
		ReconnectInitial: 20 * time.Millisecond,
		ReconnectMax:     100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	cli.Close()
	// Close 后 IsReconnecting 应为 false
	if cli.IsReconnecting() {
		t.Fatal("should not reconnect after explicit Close")
	}
}

// 回归：bidi 流在连接断开时不应 panic（failPending 不得对 bidi 流解引用 nil handler）。
// 历史 bug：failPending 遍历 streams 调 sh.handler.OnError，但 bidi 流 handler 为 nil → SIGSEGV。
// 触发条件：连接断开时仍有未结束的 bidi 流在 c.streams 中。
func TestClientBidiStreamDisconnectNoPanic(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.RegisterBidiStream(bidiServiceKey, "bidiEcho", &bidiEchoHandler{})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	cli, err := DialWithConfig(srv.Addr(), Config{
		AutoReconnect:    true,
		ReconnectInitial: 20 * time.Millisecond,
		ReconnectMax:     200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	bs, err := cli.InvokeBidiStream(bidiServiceKey, "bidiEcho", nil,
		func() proto.Message { return &pb.EchoResp{} }, 0)
	if err != nil {
		t.Fatalf("invoke bidi: %v", err)
	}
	// 等 readLoop 进入 Read 等待（避免 STREAM_OPEN 建链与断开竞态导致 readLoop 未就绪）
	time.Sleep(50 * time.Millisecond)
	// 不 CloseSend，保持流在途，强制断开 → 触发 onConnLost→failPending（历史崩溃点）
	srv.DisconnectAll()

	// Recv 应在合理时间内返回（错误或 EOF），而非永久挂起或 panic。
	// 容忍重连导致的时序抖动，给 5s 余量。
	recvDone := make(chan struct{})
	go func() {
		_, _ = bs.Recv()
		close(recvDone)
	}()
	select {
	case <-recvDone:
		// Recv 返回即符合预期：failPending 正确通知了 bidi 流，未 nil 解引用 panic
	case <-time.After(5 * time.Second):
		t.Fatal("bidi Recv hung after disconnect (failPending did not notify bidi stream)")
	}
}
