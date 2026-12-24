package client

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/governance"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// 端到端治理：Go server 限流（容量1）+ Go client 熔断（错误率驱动开路）。
func TestGovernanceEndToEnd(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			proto.Unmarshal(paramBytes[0], &req)
			return &pb.EchoResp{Message: req.GetMessage(), From: "gov-server"}, nil
		})
	// Provider 端限流：容量1，每秒补1（测试瞬时：第2个请求被拒）
	srv.SetRateLimiter(governance.NewTokenBucketRateLimiter(1, 1))
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Stop()

	_, port, _ := net.SplitHostPort(srv.Addr())
	cli, err := Dial("127.0.0.1:" + port)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	cb := governance.NewSlidingWindowCircuitBreaker(0.5, time.Second, time.Hour, 1)
	opts := governance.CallOptions{
		Timeout:        2 * time.Second,
		Retries:        0, // failfast，避免重试掩盖限流
		RecordOn:       []string{"LIMIT"},
		CircuitBreaker: cb,
	}

	// 第1次调用：拿到令牌，成功
	var resp pb.EchoResp
	if err := cli.CallWithGovernance(context.Background(),
		"default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "ok"}}, &resp, opts); err != nil {
		t.Fatalf("first call should succeed, got %v", err)
	}
	if resp.GetFrom() != "gov-server" {
		t.Fatalf("unexpected resp: %+v", &resp)
	}

	// 第2次调用：令牌耗尽，Provider 回写 LIMIT 错误；client 收到错误，熔断计入失败 → OPEN
	var resp2 pb.EchoResp
	err = cli.CallWithGovernance(context.Background(),
		"default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "rate"}}, &resp2, opts)
	if err == nil {
		t.Fatal("second call should be rate-limited")
	}
	if !strings.Contains(err.Error(), "LIMIT") {
		t.Fatalf("expected LIMIT error, got %v", err)
	}
	if cb.State("default/demo.EchoService:1.0.0") != governance.StateOpen {
		t.Fatal("circuit should be open after rate-limit error")
	}

	// 第3次调用：熔断开路，直接短路，不再发请求
	var resp3 pb.EchoResp
	err = cli.CallWithGovernance(context.Background(),
		"default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "short"}}, &resp3, opts)
	if err == nil {
		t.Fatal("third call should be short-circuited by open circuit")
	}
	if !strings.Contains(err.Error(), "circuit open") {
		t.Fatalf("expected circuit-open error, got %v", err)
	}
}
