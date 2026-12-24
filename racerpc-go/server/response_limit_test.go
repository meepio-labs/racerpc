package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/errcode"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"google.golang.org/protobuf/proto"
)

const responseLimitServiceKey = "default/demo.ResponseLimitService:1.0.0"

func TestOversizedUnaryResponseReturnsSerializeAndKeepsConnection(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.Register(responseLimitServiceKey, "too_large",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: strings.Repeat("x", frame.MaxBodyLength+1)}, nil
		})
	srv.Register(responseLimitServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage()}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var oversized pb.EchoResp
	err = c.CallCtx(ctx, responseLimitServiceKey, "too_large",
		[]proto.Message{&pb.EchoReq{Message: "x"}}, &oversized)
	var rpcErr *client.RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != errcode.SERIALIZE ||
		!strings.Contains(rpcErr.Message, "provider failed to encode response") {
		t.Fatalf("err = %v, want SERIALIZE provider encode failure", err)
	}

	var resp pb.EchoResp
	if err := c.CallCtx(ctx, responseLimitServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "after"}}, &resp); err != nil {
		t.Fatalf("call after failure: %v", err)
	}
	if resp.GetMessage() != "after" {
		t.Fatalf("message = %q, want after", resp.GetMessage())
	}
}
