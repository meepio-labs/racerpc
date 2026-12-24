package client

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// floodBidiHandler 建立流后持续推送，直到被客户端 RST 取消。
// 用于验证客户端入站队列满时只结束该流，不阻塞整条连接的读循环。
type floodBidiHandler struct {
	started chan struct{}
	stopped chan error
}

func (h *floodBidiHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (h *floodBidiHandler) Handle(recv *server.BidiReceiver, sender *server.StreamSender) error {
	select {
	case <-h.started:
	default:
		close(h.started)
	}
	for {
		if err := sender.Send(&pb.EchoResp{Message: "flood", From: "flood"}); err != nil {
			h.stopped <- err
			return nil
		}
		time.Sleep(100 * time.Microsecond)
	}
}

// 客户端入站队列溢出：同连接的 unary 仍能正常完成，溢出的流返回 LIMIT，
// 并回 STREAM_RST 让 Provider 停止推送。
func TestGoBidiClientRecvQueueOverflow(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	handler := &floodBidiHandler{started: make(chan struct{}), stopped: make(chan error, 1)}
	srv.RegisterBidiStream(bidiServiceKey, "flood", handler)
	srv.Register(bidiServiceKey, "echo", func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
		var req pb.EchoReq
		if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
			return nil, err
		}
		return &pb.EchoResp{Message: req.GetMessage(), From: "go-server"}, nil
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := DialWithConfig(srv.Addr(), Config{StreamRecvQueueSize: 8})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	bs, err := c.InvokeBidiStream(bidiServiceKey, "flood", nil,
		func() proto.Message { return &pb.EchoResp{} }, 0)
	if err != nil {
		t.Fatalf("invoke bidi: %v", err)
	}
	select {
	case <-handler.started:
	case <-time.After(2 * time.Second):
		t.Fatal("bidi handler never started")
	}

	// 业务完全不 Recv，队列必然溢出；同连接上的 unary 不能被读循环拖住。
	type callResult struct {
		resp *pb.EchoResp
		err  error
	}
	unary := make(chan callResult, 1)
	go func() {
		var resp pb.EchoResp
		err := c.Call(bidiServiceKey, "echo", []proto.Message{&pb.EchoReq{Message: "still-alive"}}, &resp)
		unary <- callResult{resp: &resp, err: err}
	}()
	select {
	case got := <-unary:
		if got.err != nil {
			t.Fatalf("unary on flooded connection: %v", got.err)
		}
		if got.resp.GetMessage() != "still-alive" {
			t.Fatalf("unexpected unary response: %+v", &got.resp)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("unary call blocked by bidi backpressure")
	}

	// 测试自己不能一直 Recv，否则消费速度会超过推送速度、队列永远不溢出。
	select {
	case <-bs.state.done:
	case <-time.After(5 * time.Second):
		t.Fatal("bidi stream did not end after recv queue overflow")
	}
	var terminal error
	for {
		if _, err := bs.Recv(); err != nil {
			terminal = err
			break
		}
	}
	if !strings.Contains(terminal.Error(), "bidi receive queue full") {
		t.Fatalf("recv terminal error = %v, want queue full LIMIT", terminal)
	}

	select {
	case err := <-handler.stopped:
		if !errors.Is(err, server.ErrStreamCancelled) {
			t.Fatalf("provider send error = %v, want ErrStreamCancelled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("provider did not stop pushing after client STREAM_RST")
	}
}
