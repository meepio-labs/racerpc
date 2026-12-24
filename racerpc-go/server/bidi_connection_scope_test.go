package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"google.golang.org/protobuf/proto"
)

type connectionEchoBidiHandler struct {
	started chan struct{}
}

func (h *connectionEchoBidiHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (h *connectionEchoBidiHandler) Handle(recv *BidiReceiver, sender *StreamSender) error {
	select {
	case h.started <- struct{}{}:
	default:
	}
	msg, err := recv.Recv()
	if err != nil {
		return err
	}
	req, ok := msg.(*pb.EchoReq)
	if !ok {
		return errors.New("BAD_REQUEST: unexpected bidi message type")
	}
	return sender.Send(&pb.EchoResp{Message: "echo:" + req.GetMessage()})
}

// 两个客户端都会从 streamId=1 开始；服务端必须把同一 streamId 的 bidi 会话
// 按连接隔离，否则后一个 OPEN 会覆盖前一个接收队列。
func TestBidiStreamsAreIsolatedByConnection(t *testing.T) {
	srv := New("127.0.0.1:0")
	handler := &connectionEchoBidiHandler{started: make(chan struct{}, 2)}
	srv.RegisterBidiStream(inflightServiceKey, "echo", handler)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	firstClient, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial first client: %v", err)
	}
	t.Cleanup(func() { _ = firstClient.Close() })
	secondClient, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial second client: %v", err)
	}
	t.Cleanup(func() { _ = secondClient.Close() })

	first, err := firstClient.InvokeBidiStream(inflightServiceKey, "echo", nil,
		func() proto.Message { return &pb.EchoResp{} }, 0)
	if err != nil {
		t.Fatalf("open first bidi: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })
	second, err := secondClient.InvokeBidiStream(inflightServiceKey, "echo", nil,
		func() proto.Message { return &pb.EchoResp{} }, 0)
	if err != nil {
		t.Fatalf("open second bidi: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })

	for i := 0; i < 2; i++ {
		select {
		case <-handler.started:
		case <-time.After(2 * time.Second):
			t.Fatal("both bidi handlers should start")
		}
	}

	if err := first.Send(&pb.EchoReq{Message: "first"}); err != nil {
		t.Fatalf("send first: %v", err)
	}
	type recvResult struct {
		msg proto.Message
		err error
	}
	received := make(chan recvResult, 1)
	go func() {
		msg, err := first.Recv()
		received <- recvResult{msg: msg, err: err}
	}()
	select {
	case got := <-received:
		if got.err != nil {
			t.Fatalf("first Recv: %v", got.err)
		}
		if message := got.msg.(*pb.EchoResp).GetMessage(); message != "echo:first" {
			t.Fatalf("first response = %q, want echo:first", message)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first stream did not receive its own response")
	}
}

type disconnectBidiHandler struct {
	started  chan struct{}
	finished chan error
}

func (h *disconnectBidiHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (h *disconnectBidiHandler) Handle(recv *BidiReceiver, sender *StreamSender) error {
	close(h.started)
	_, err := recv.Recv()
	h.finished <- err
	return err
}

// 客户端直接断开连接时，服务端必须唤醒阻塞在 Recv 的 bidi handler，
// 并在 handler 返回后归还在途配额。
func TestBidiHandlerWakesOnConnectionClose(t *testing.T) {
	srv := New("127.0.0.1:0")
	handler := &disconnectBidiHandler{
		started:  make(chan struct{}),
		finished: make(chan error, 1),
	}
	srv.RegisterBidiStream(inflightServiceKey, "wait", handler)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := c.InvokeBidiStream(inflightServiceKey, "wait", nil,
		func() proto.Message { return &pb.EchoResp{} }, 0); err != nil {
		_ = c.Close()
		t.Fatalf("open bidi: %v", err)
	}
	select {
	case <-handler.started:
	case <-time.After(2 * time.Second):
		_ = c.Close()
		t.Fatal("bidi handler never started")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}

	select {
	case err := <-handler.finished:
		if !errors.Is(err, ErrStreamCancelled) {
			t.Fatalf("handler Recv error = %v, want ErrStreamCancelled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("bidi handler did not wake after connection close")
	}
	// handler 从 Recv 返回后才会走到配额释放，这里等释放完成再断言，
	// 否则读 finished 与 defer release 之间会随机抢跑。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.InFlight() != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.InFlight() != 0 {
		t.Fatalf("inflight = %d after bidi connection close, want 0", srv.InFlight())
	}
}
