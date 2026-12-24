package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"google.golang.org/protobuf/proto"
)

// slowBidiHandler 模拟业务迟迟不 Recv 的双向流。入站队列溢出后，
// Recv 应在排空已缓存消息后返回框架终止原因。
type slowBidiHandler struct {
	started chan struct{}
	release chan struct{}
	recvErr chan error
}

func (h *slowBidiHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (h *slowBidiHandler) Handle(recv *BidiReceiver, sender *StreamSender) error {
	close(h.started)
	select {
	case <-h.release:
	case <-time.After(5 * time.Second):
	}
	var err error
	for i := 0; i < 256; i++ {
		if _, err = recv.Recv(); err != nil {
			break
		}
	}
	h.recvErr <- err
	return err
}

// 服务端入站队列溢出：慢 bidi 消费者不能阻塞同连接的 unary，
// 溢出的流以 LIMIT 重置，handler 随后能读到框架终止原因。
func TestServerBidiSlowConsumerDoesNotBlockConnection(t *testing.T) {
	srv := New("127.0.0.1:0")
	handler := &slowBidiHandler{
		started: make(chan struct{}),
		release: make(chan struct{}),
		recvErr: make(chan error, 1),
	}
	srv.RegisterBidiStream(inflightServiceKey, "slow", handler)
	srv.Register(inflightServiceKey, "echo", func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
		var req pb.EchoReq
		if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
			return nil, err
		}
		return &pb.EchoResp{Message: req.GetMessage(), From: "go-server"}, nil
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

	bs, err := c.InvokeBidiStream(inflightServiceKey, "slow", nil,
		func() proto.Message { return &pb.EchoResp{} }, 0)
	if err != nil {
		t.Fatalf("invoke bidi: %v", err)
	}
	select {
	case <-handler.started:
	case <-time.After(2 * time.Second):
		t.Fatal("bidi handler never started")
	}

	for i := 0; i < 200; i++ {
		if err := bs.Send(&pb.EchoReq{Message: "x"}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}

	// 同一连接上的 unary 必须正常返回；旧实现会卡在满队列的读循环里。
	type callResult struct {
		resp *pb.EchoResp
		err  error
	}
	unary := make(chan callResult, 1)
	go func() {
		var resp pb.EchoResp
		err := c.Call(inflightServiceKey, "echo", []proto.Message{&pb.EchoReq{Message: "alive"}}, &resp)
		unary <- callResult{resp: &resp, err: err}
	}()
	select {
	case got := <-unary:
		if got.err != nil {
			t.Fatalf("unary on slow bidi connection: %v", got.err)
		}
		if got.resp.GetMessage() != "alive" {
			t.Fatalf("unexpected unary response: %+v", &got.resp)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("unary call blocked by slow bidi consumer")
	}

	// 客户端应收到服务端回的 LIMIT RST。
	var terminal error
	deadline := time.After(5 * time.Second)
	for terminal == nil {
		select {
		case <-deadline:
			t.Fatal("bidi stream did not end after server queue overflow")
		default:
		}
		if _, err := bs.Recv(); err != nil {
			terminal = err
		}
	}
	if !strings.Contains(terminal.Error(), "bidi receive queue full") {
		t.Fatalf("recv terminal error = %v, want queue full LIMIT", terminal)
	}

	close(handler.release)
	select {
	case err := <-handler.recvErr:
		if err == nil || !strings.Contains(err.Error(), "bidi receive queue full") {
			t.Fatalf("provider Recv error = %v, want queue full LIMIT", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("provider Recv did not observe queue overflow")
	}
}
