package server

import (
	"context"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/client"
	"google.golang.org/protobuf/proto"
)

const inflightServiceKey = "default/demo.EchoService:1.0.0"

// 背压单元：maxInflight=2 时，第 3 次 acquire 应失败；release 后恢复。
// 注：Go server 当前 serve 单 goroutine 串行 read+handle，端到端背压需 handle 异步化
// （架构级改动，单独立项）。此处验证 inflight semaphore 本身正确。
func TestServerBackpressureSemaphore(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(2)
	srv.drainMu.Lock()
	srv.draining = false
	srv.drainMu.Unlock()

	if !srv.acquireInflight() {
		t.Fatalf("acquire 1 failed")
	}
	if !srv.acquireInflight() {
		t.Fatalf("acquire 2 failed")
	}
	if srv.acquireInflight() {
		t.Fatalf("acquire 3 should fail (over limit)")
	}
	if srv.InFlight() != 2 {
		t.Fatalf("inflight=%d want 2", srv.InFlight())
	}
	srv.releaseInflight()
	if srv.InFlight() != 1 {
		t.Fatalf("after release inflight=%d want 1", srv.InFlight())
	}
	if !srv.acquireInflight() {
		t.Fatalf("acquire after release should succeed")
	}
	srv.releaseInflight()
	srv.releaseInflight()
	if srv.InFlight() != 0 {
		t.Fatalf("final inflight=%d want 0", srv.InFlight())
	}
}

// draining 时 acquire 应失败。
func TestServerBackpressureDrainingRejects(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(10)
	srv.markDraining()
	if srv.acquireInflight() {
		t.Fatalf("acquire during draining should fail")
	}
	if !srv.IsDraining() {
		t.Fatalf("expect draining=true")
	}
}

// 优雅停机：Shutdown 后新请求失败。
func TestServerGracefulShutdown(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			proto.Unmarshal(paramBytes[0], &req)
			return &pb.EchoResp{Message: req.GetMessage(), From: "go"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	var resp pb.EchoResp
	if err := c.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp); err != nil {
		t.Fatalf("pre-shutdown call failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !srv.Shutdown(ctx) {
		t.Fatalf("expect drained=true")
	}

	err = c.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "after"}}, &resp)
	if err == nil {
		t.Fatalf("expect call after shutdown to fail, got nil")
	}
	c.Close()
}

// Shutdown 等在途归零：有在途时不立即关，完成后归零返回。
func TestServerShutdownWaitsInflight(t *testing.T) {
	srv := New("127.0.0.1:0")
	started := make(chan struct{})
	proceed := make(chan struct{})
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			close(started)
			<-proceed
			return &pb.EchoResp{Message: "done"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	go func() {
		var resp pb.EchoResp
		c.Call(inflightServiceKey, "echo", []proto.Message{&pb.EchoReq{Message: "inflight"}}, &resp)
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan bool)
	go func() { done <- srv.Shutdown(ctx) }()
	select {
	case <-done:
		t.Fatalf("shutdown returned before inflight drained")
	case <-time.After(200 * time.Millisecond):
	}
	close(proceed)
	select {
	case drained := <-done:
		if !drained {
			t.Fatalf("expect drained=true")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("shutdown timed out")
	}
}
