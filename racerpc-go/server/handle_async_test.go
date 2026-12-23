package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/client"
	"google.golang.org/protobuf/proto"
)

// 设计稿批次 6⑧：unary handle 异步化后，同连接多请求应并发执行 handler，
// inflight 上限能真正触发背压，慢 handler 不阻塞同连接后续请求。

// 1. 单连接并发：N 个 handler 各 sleep 200ms，并发执行总耗时 ≈ 200ms 而非 N×200ms。
func TestServerConcurrentInflight(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(16)
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			time.Sleep(200 * time.Millisecond)
			var req pb.EchoReq
			proto.Unmarshal(paramBytes[0], &req)
			return &pb.EchoResp{Message: req.GetMessage()}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	const N = 5
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			var resp pb.EchoResp
			if err := c.Call(inflightServiceKey, "echo",
				[]proto.Message{&pb.EchoReq{Message: "c"}}, &resp); err != nil {
				t.Errorf("call: %v", err)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	// 串行模型下 5×200ms=1s；异步并发应 < 1s（留余量判 600ms）。
	if elapsed > 600*time.Millisecond {
		t.Fatalf("concurrent inflight not async: elapsed=%v want <600ms", elapsed)
	}
}

// 2. inflight 上限触发背压：上限 2，发 5 个慢请求，至少 3 个收到 LIMIT。
func TestServerInflightLimit(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(2)
	gate := make(chan struct{})
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			<-gate
			return &pb.EchoResp{Message: "ok"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	gateClosed := false
	defer func() {
		if !gateClosed {
			close(gate)
		}
		srv.Shutdown(context.Background())
	}()

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	const N = 5
	var wg sync.WaitGroup
	var limitCnt, okCnt int32
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			var resp pb.EchoResp
			err := c.Call(inflightServiceKey, "echo",
				[]proto.Message{&pb.EchoReq{Message: "x"}}, &resp)
			if err == nil {
				atomic.AddInt32(&okCnt, 1)
				return
			}
			// 期望超限请求拿到 LIMIT（错误码字串包含 "server busy" 或 LIMIT）
			if errors.Is(err, errLimitSentinel) || containsAny(err.Error(), "server busy", "LIMIT") {
				atomic.AddInt32(&limitCnt, 1)
			}
		}()
	}
	// 等足够时间让 5 个请求都派发到 server
	time.Sleep(300 * time.Millisecond)
	gateClosed = true
	close(gate)
	wg.Wait()

	if int(limitCnt) < 3 {
		t.Fatalf("limitCnt=%d want >=3 (inflight cap not enforced end-to-end)", limitCnt)
	}
	if int(okCnt) > 2 {
		t.Fatalf("okCnt=%d want <=2 (cap=2)", okCnt)
	}
}

// 3. 慢 handler 不阻塞同连接后续请求：A sleep 500ms，B 立即返回，B 应在 100ms 内拿到响应。
func TestServerSlowHandlerNoBlockNext(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(16)
	srv.Register(inflightServiceKey, "slow",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			time.Sleep(500 * time.Millisecond)
			return &pb.EchoResp{Message: "slow"}, nil
		})
	srv.Register(inflightServiceKey, "fast",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: "fast"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	go func() {
		var resp pb.EchoResp
		c.Call(inflightServiceKey, "slow", []proto.Message{&pb.EchoReq{}}, &resp)
	}()
	// 让 slow 先派发到 server 占住 read 路径
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	var resp pb.EchoResp
	if err := c.Call(inflightServiceKey, "fast",
		[]proto.Message{&pb.EchoReq{}}, &resp); err != nil {
		t.Fatalf("fast call: %v", err)
	}
	elapsed := time.Since(start)
	// 串行模型下 fast 会被 slow 阻塞到 ~500ms；异步应 < 200ms。
	if elapsed > 200*time.Millisecond {
		t.Fatalf("fast blocked by slow: elapsed=%v want <200ms", elapsed)
	}
}

// 4. handler 超时：handler sleep 2s，handlerTimeout=200ms，client 应在 ~200ms 内收到 TIMEOUT。
func TestServerHandlerTimeout(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(16)
	srv.SetHandlerTimeout(200 * time.Millisecond)
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			time.Sleep(2 * time.Second)
			return &pb.EchoResp{Message: "should-not-reach"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	start := time.Now()
	var resp pb.EchoResp
	err = c.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "t"}}, &resp)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("expect timeout error, got nil")
	}
	if elapsed > 600*time.Millisecond {
		t.Fatalf("timeout not returned fast: elapsed=%v want <600ms", elapsed)
	}
	// 错误码语义应包含 TIMEOUT
	if !containsAny(err.Error(), "TIMEOUT", "timeout") {
		t.Fatalf("expect TIMEOUT error, got: %v", err)
	}
}

// 5. handler panic 不泄漏：panic 后 inflight 归零、连接存活。
func TestServerHandlerPanicNoLeak(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(4)
	var panicOnce sync.Once
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			panicOnce.Do(func() { panic("boom") })
			return &pb.EchoResp{Message: "ok"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	// 第一次触发 panic
	var resp pb.EchoResp
	_ = c.Call(inflightServiceKey, "echo", []proto.Message{&pb.EchoReq{}}, &resp)
	// 等 inflight 释放
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && srv.InFlight() > 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.InFlight() != 0 {
		t.Fatalf("inflight leaked after panic: %d", srv.InFlight())
	}
	// 第二次正常调用，证明连接存活、handler 仍可工作
	if err := c.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "again"}}, &resp); err != nil {
		t.Fatalf("call after panic failed: %v", err)
	}
	if resp.GetMessage() != "ok" {
		t.Fatalf("resp after panic: %q", resp.GetMessage())
	}
}

// 6. 默认 inflight 上限 1024：不设 SetMaxInflight 时也有上限。
func TestServerDefaultInflightCap(t *testing.T) {
	srv := New("127.0.0.1:0")
	if srv.maxInflight != 1024 {
		t.Fatalf("default maxInflight=%d want 1024", srv.maxInflight)
	}
	if srv.inflightSem == nil || cap(srv.inflightSem) != 1024 {
		t.Fatalf("default inflightSem not initialized to cap=1024")
	}
}

// 7. 超时后 inflight 仍占用直到 handler 真正结束（批次 6⑧ 核验要点）：
// 超时响应回写后 inflight >0（孤儿 goroutine 可见），handler 跑完后归零。
// 防止慢 handler 超时孤儿在背压下不可见、无上限累积。
func TestServerInflightHeldUntilHandlerDone(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(16)
	srv.SetHandlerTimeout(150 * time.Millisecond)
	handlerDone := make(chan struct{})
	srv.Register(inflightServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			time.Sleep(800 * time.Millisecond) // 远超 150ms 超时
			close(handlerDone)
			return &pb.EchoResp{Message: "late"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	// 触发超时
	go func() {
		var resp pb.EchoResp
		c.Call(inflightServiceKey, "echo", []proto.Message{&pb.EchoReq{}}, &resp)
	}()
	// 等超时响应已回写（>150ms），但 handler 还在跑（800ms 未到）
	time.Sleep(300 * time.Millisecond)
	if srv.InFlight() == 0 {
		t.Fatalf("inflight=0 after timeout response, want >0 (handler still running, orphan must be visible to backpressure)")
	}
	// 等 handler 真正结束
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("handler did not finish")
	}
	// handler 结束后 inflight 应归零
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && srv.InFlight() > 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.InFlight() != 0 {
		t.Fatalf("inflight=%d after handler done, want 0", srv.InFlight())
	}
}

// containsAny 任一子串命中即 true。
func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if len(sub) > 0 && indexOf(s, sub) >= 0 {
			return true
		}
	}
	return false
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// errLimitSentinel 占位：当前 client 未导出 LIMIT 哨兵，靠错误字串匹配。
var errLimitSentinel = errors.New("LIMIT")
