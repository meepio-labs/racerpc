package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"google.golang.org/protobuf/proto"
)

// 服务/方法级并发上限（对齐 Java setServiceMaxInflight/setMethodMaxInflight）：
// 慢方法只耗尽自己的配额，同进程其他方法仍可正常服务。

func methodLimitCount(srv *Server, serviceKey, methodName string) int {
	srv.limitMu.Lock()
	defer srv.limitMu.Unlock()
	return srv.methodInflight[serviceKey+"#"+methodName]
}

func serviceLimitCount(srv *Server, serviceKey string) int {
	srv.limitMu.Lock()
	defer srv.limitMu.Unlock()
	return srv.serviceInflight[serviceKey]
}

// 1. 方法级上限：slow 配额 1 被占满时返回 LIMIT，同服务 fast 不受影响。
func TestServerMethodInflightIsolation(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMethodMaxInflight(inflightServiceKey, "slow", 1)
	gate := make(chan struct{})
	inHandler := make(chan struct{}, 1)
	srv.Register(inflightServiceKey, "slow",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			select {
			case inHandler <- struct{}{}:
			default:
			}
			<-gate
			return &pb.EchoResp{Message: "slow"}, nil
		})
	srv.Register(inflightServiceKey, "fast",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: "fast"}, nil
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
	var limitCnt int32
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			var resp pb.EchoResp
			err := c.Call(inflightServiceKey, "slow",
				[]proto.Message{&pb.EchoReq{Message: "x"}}, &resp)
			if err != nil && containsAny(err.Error(), "server busy", "LIMIT") {
				atomic.AddInt32(&limitCnt, 1)
			}
		}()
	}
	select {
	case <-inHandler:
	case <-time.After(2 * time.Second):
		t.Fatal("slow handler never started")
	}
	// 等其余请求被拒后再确认 fast 仍可用
	time.Sleep(300 * time.Millisecond)

	fastDone := make(chan error, 1)
	go func() {
		var resp pb.EchoResp
		fastDone <- c.Call(inflightServiceKey, "fast",
			[]proto.Message{&pb.EchoReq{Message: "f"}}, &resp)
	}()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatalf("fast call rejected while slow saturated: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("fast call blocked by saturated slow method")
	}

	gateClosed = true
	close(gate)
	wg.Wait()
	if int(limitCnt) < N-1 {
		t.Fatalf("limitCnt=%d want >=%d (method cap=1 not enforced)", limitCnt, N-1)
	}
	if got := methodLimitCount(srv, inflightServiceKey, "slow"); got != 0 {
		t.Fatalf("method inflight leaked after release: %d", got)
	}
}

// 2. 服务级上限：未单独配置方法上限时，同服务不同方法共享配额。
func TestServerServiceInflightLimit(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetServiceMaxInflight(inflightServiceKey, 1)
	gate := make(chan struct{})
	inHandler := make(chan struct{}, 1)
	srv.Register(inflightServiceKey, "slow",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			inHandler <- struct{}{}
			<-gate
			return &pb.EchoResp{Message: "slow"}, nil
		})
	srv.Register(inflightServiceKey, "fast",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: "fast"}, nil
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

	slowDone := make(chan error, 1)
	go func() {
		var resp pb.EchoResp
		slowDone <- c.Call(inflightServiceKey, "slow",
			[]proto.Message{&pb.EchoReq{Message: "x"}}, &resp)
	}()
	select {
	case <-inHandler:
	case <-time.After(2 * time.Second):
		t.Fatal("slow handler never started")
	}

	var resp pb.EchoResp
	err = c.Call(inflightServiceKey, "fast", []proto.Message{&pb.EchoReq{Message: "f"}}, &resp)
	if err == nil || !containsAny(err.Error(), "server busy", "LIMIT") {
		t.Fatalf("fast call err=%v want LIMIT (service cap=1)", err)
	}

	gateClosed = true
	close(gate)
	if err := <-slowDone; err != nil {
		t.Fatalf("slow call: %v", err)
	}
	if got := serviceLimitCount(srv, inflightServiceKey); got != 0 {
		t.Fatalf("service inflight leaked after release: %d", got)
	}
}

// 3. 非法配置在启动前就暴露，避免运行期静默不生效。
func TestSetInflightLimitsValidation(t *testing.T) {
	srv := New("127.0.0.1:0")
	for name, fn := range map[string]func(){
		"empty service":   func() { srv.SetServiceMaxInflight(" ", 1) },
		"zero service":    func() { srv.SetServiceMaxInflight("svc", 0) },
		"empty method":    func() { srv.SetMethodMaxInflight("svc", "", 1) },
		"hash method":     func() { srv.SetMethodMaxInflight("svc", "a#b", 1) },
		"negative method": func() { srv.SetMethodMaxInflight("svc", "m", -1) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("%s: want panic", name)
				}
			}()
			fn()
		}()
	}
}
