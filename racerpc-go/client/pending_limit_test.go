package client

import (
	"errors"
	"net"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// 单连接在途上限：占满一个名额后，第二个 unary 调用立即返回 LIMIT，
// 名额释放后恢复正常。对应 Java setConnectionLimits(..., pendingPerConnection)。
func TestCallRejectsWhenPendingLimitReached(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "blocking",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			entered <- struct{}{}
			<-release
			return &pb.EchoResp{Message: "done"}, nil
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
	cli.SetMaxPendingPerConnection(1)

	firstErr := make(chan error, 1)
	go func() {
		var resp pb.EchoResp
		firstErr <- cli.CallCtx(t.Context(), "default/demo.EchoService:1.0.0", "blocking",
			[]proto.Message{&pb.EchoReq{Message: "first"}}, &resp)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first call did not reach server")
	}

	start := time.Now()
	var resp pb.EchoResp
	err = cli.CallCtx(t.Context(), "default/demo.EchoService:1.0.0", "blocking",
		[]proto.Message{&pb.EchoReq{Message: "second"}}, &resp)
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("over-limit call should fail fast, took %v", elapsed)
	}
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != "LIMIT" {
		t.Fatalf("expected LIMIT error, got %T: %v", err, err)
	}

	close(release)
	select {
	case err := <-firstErr:
		if err != nil {
			t.Fatalf("first call should succeed after release: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first call did not finish")
	}

	// 名额归还后再次调用应成功。
	if err := cli.CallCtx(t.Context(), "default/demo.EchoService:1.0.0", "blocking",
		[]proto.Message{&pb.EchoReq{Message: "third"}}, &resp); err != nil {
		t.Fatalf("call after release: %v", err)
	}
}

// 进行中的流与 unary 共享同一配额：流占满名额时 unary 立即返回 LIMIT。
func TestStreamOccupiesPendingSlot(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := server.New("127.0.0.1:0")
	srv.RegisterStream("default/demo.EchoService:1.0.0", "blockedstream",
		&blockedStreamHandler{entered: entered, release: release})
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
	cli.SetMaxPendingPerConnection(1)

	streamErr := make(chan error, 1)
	go func() {
		streamErr <- cli.InvokeStream("default/demo.EchoService:1.0.0", "blockedstream",
			[]proto.Message{&pb.EchoReq{Message: "s"}},
			func() proto.Message { return &pb.EchoResp{} },
			&discardStreamHandler{}, 5000)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not reach server")
	}

	var resp pb.EchoResp
	err = cli.CallCtx(t.Context(), "default/demo.EchoService:1.0.0", "blockedstream",
		[]proto.Message{&pb.EchoReq{Message: "u"}}, &resp)
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != "LIMIT" {
		t.Fatalf("expected LIMIT while stream holds the slot, got %T: %v", err, err)
	}

	close(release)
	select {
	case err := <-streamErr:
		if err != nil {
			t.Fatalf("stream should complete: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish")
	}
}

type blockedStreamHandler struct {
	entered chan struct{}
	release chan struct{}
}

type discardStreamHandler struct{}

func (h *discardStreamHandler) OnData(seq int, m proto.Message) {}
func (h *discardStreamHandler) OnComplete()                   {}
func (h *discardStreamHandler) OnError(err error)             {}

func (h *blockedStreamHandler) Handle(paramTypes []string, paramBytes [][]byte, sender *server.StreamSender) error {
	h.entered <- struct{}{}
	<-h.release
	if err := sender.Send(&pb.EchoResp{Message: "one"}); err != nil {
		return err
	}
	return sender.Close()
}
