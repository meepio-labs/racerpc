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

// bufferLimitHandler 先卡住不读，让首帧就撞上字节预算。
type bufferLimitHandler struct {
	started chan struct{}
	release chan struct{}
	recvErr chan error
}

func (h *bufferLimitHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (h *bufferLimitHandler) Handle(recv *BidiReceiver, sender *StreamSender) error {
	close(h.started)
	select {
	case <-h.release:
	case <-time.After(5 * time.Second):
	}
	var err error
	for i := 0; i < 8; i++ {
		if _, err = recv.Recv(); err != nil {
			break
		}
	}
	h.recvErr <- err
	return err
}

// 条数没满但字节超限时，只重置该流；同连接的 unary 正常，handler 能拿到 LIMIT。
func TestServerBidiByteBudgetResetsOnlyThatStream(t *testing.T) {
	srv := New("127.0.0.1:0")
	if defaultBidiRecvBufferBytes != 32<<20 {
		t.Fatalf("default bidi recv buffer = %d, want 32 MiB", defaultBidiRecvBufferBytes)
	}
	srv.SetBidiRecvBufferBytes(8)
	handler := &bufferLimitHandler{
		started: make(chan struct{}),
		release: make(chan struct{}),
		recvErr: make(chan error, 1),
	}
	srv.RegisterBidiStream(inflightServiceKey, "buffer", handler)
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

	bs, err := c.InvokeBidiStream(inflightServiceKey, "buffer", nil,
		func() proto.Message { return &pb.EchoResp{} }, 0)
	if err != nil {
		t.Fatalf("invoke bidi: %v", err)
	}
	select {
	case <-handler.started:
	case <-time.After(2 * time.Second):
		t.Fatal("bidi handler never started")
	}

	if err := bs.Send(&pb.EchoReq{Message: "payload-larger-than-budget"}); err != nil {
		t.Fatalf("send: %v", err)
	}

	var resp pb.EchoResp
	if err := c.Call(inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "alive"}}, &resp); err != nil {
		t.Fatalf("unary on same connection: %v", err)
	}
	if resp.GetMessage() != "alive" {
		t.Fatalf("unexpected unary response: %+v", &resp)
	}

	var terminal error
	deadline := time.After(5 * time.Second)
	for terminal == nil {
		select {
		case <-deadline:
			t.Fatal("bidi stream did not end after provider buffer overflow")
		default:
		}
		if _, err := bs.Recv(); err != nil {
			terminal = err
		}
	}
	if !strings.Contains(terminal.Error(), "bidi receive buffer full") {
		t.Fatalf("recv terminal error = %v, want buffer full LIMIT", terminal)
	}

	close(handler.release)
	select {
	case err := <-handler.recvErr:
		if err == nil || !strings.Contains(err.Error(), "bidi receive buffer full") {
			t.Fatalf("provider Recv error = %v, want buffer full LIMIT", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("provider Recv did not observe buffer overflow")
	}
}
