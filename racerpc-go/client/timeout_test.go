package client

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// 调用级超时：server handler 慢于 client 超时 → client 返回 TIMEOUT，不无限阻塞。
func TestClientCallCtxTimeout(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "slow",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			time.Sleep(500 * time.Millisecond)
			return &pb.EchoResp{Message: "slow", From: "go-server"}, nil
		})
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

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	var resp pb.EchoResp
	err = cli.CallCtx(ctx, "default/demo.EchoService:1.0.0", "slow",
		[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	var te *TimeoutError
	if !errors.As(err, &te) {
		t.Fatalf("expected *TimeoutError, got %T: %v", err, err)
	}
	if te.Code() != "TIMEOUT" {
		t.Fatalf("expected code TIMEOUT, got %s", te.Code())
	}
	// 应在超时附近返回，而不是等到 handler 完成（500ms）
	if elapsed > 300*time.Millisecond {
		t.Fatalf("timeout returned too late: %v", elapsed)
	}
}

// Dial 超时：连到无监听的端口，应在 dialTimeout 内快速失败。
func TestClientDialTimeout(t *testing.T) {
	start := time.Now()
	_, err := DialWithConfig("127.0.0.1:1", Config{DialTimeout: 200 * time.Millisecond})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected dial error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("dial took too long: %v", elapsed)
	}
}

// 超时发生时应有 WARN 级日志输出。
func TestClientLogsCallTimeout(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "slow",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			time.Sleep(300 * time.Millisecond)
			return &pb.EchoResp{Message: "x"}, nil
		})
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

	var buf bytes.Buffer
	cli.SetLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var resp pb.EchoResp
	_ = cli.CallCtx(ctx, "default/demo.EchoService:1.0.0", "slow",
		[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp)

	out := buf.String()
	if !strings.Contains(out, "level=WARN") {
		t.Fatalf("expected WARN log on timeout, got: %s", out)
	}
	if !strings.Contains(strings.ToLower(out), "timeout") {
		t.Fatalf("expected timeout mention in log, got: %s", out)
	}
}
