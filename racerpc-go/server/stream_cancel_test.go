package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"google.golang.org/protobuf/proto"
)

// cancelAwareStreamHandler 占用调用直到 ctx 被取消，再尝试推送一条消息，
// 用于验证客户端 RST 后 Provider 侧上下文、sender 与 inflight 的行为。
type cancelAwareStreamHandler struct {
	started  chan struct{}
	finished chan error
}

// Handle 满足 StreamHandler 契约；本处理器需要 ctx，实际只会走 HandleWithContext。
func (h *cancelAwareStreamHandler) Handle(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error {
	return errors.New("cancelAwareStreamHandler requires HandleWithContext")
}

func (h *cancelAwareStreamHandler) HandleWithContext(ctx context.Context, paramTypes []string,
	paramBytes [][]byte, sender *StreamSender) error {
	select {
	case h.started <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		h.finished <- errors.New("handler ctx was not cancelled")
		return nil
	}
	h.finished <- sender.Send(&pb.EchoResp{Message: "after-cancel"})
	return nil
}

// 客户端流超时后发 STREAM_RST：Provider 的 ctx 被取消、sender 不再写连接，
// handler 返回后 inflight 与配额照常归还。
func TestClientStreamResetCancelsProviderWork(t *testing.T) {
	srv := New("127.0.0.1:0")
	handler := &cancelAwareStreamHandler{started: make(chan struct{}, 1), finished: make(chan error, 1)}
	srv.RegisterStream(inflightServiceKey, "stream", handler)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	h := &recordingStreamHandler{}
	invokeErr := c.InvokeStream(inflightServiceKey, "stream",
		[]proto.Message{&pb.EchoReq{Message: "cancel"}},
		func() proto.Message { return &pb.EchoResp{} }, h, 100)
	if invokeErr == nil || !strings.Contains(invokeErr.Error(), "stream timeout") {
		t.Fatalf("invoke err=%v want stream timeout", invokeErr)
	}
	select {
	case <-handler.started:
	case <-time.After(2 * time.Second):
		t.Fatal("stream handler never started")
	}
	select {
	case err := <-handler.finished:
		if !errors.Is(err, ErrStreamCancelled) {
			t.Fatalf("sender err=%v want ErrStreamCancelled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("provider handler did not react to client reset")
	}
	deadline := time.Now().Add(2 * time.Second)
	for srv.InFlight() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("inflight=%d after cancelled stream", srv.InFlight())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Provider 用 sender.Error 结束流时，InvokeStream 直接返回该错误，
// 与非流式调用返回错误的方式一致。
func TestInvokeStreamReturnsProviderRstError(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.RegisterStream(inflightServiceKey, "stream", streamHandlerFunc(
		func(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error {
			return sender.Error(errors.New("provider exploded"))
		}))
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	h := &recordingStreamHandler{}
	invokeErr := c.InvokeStream(inflightServiceKey, "stream",
		[]proto.Message{&pb.EchoReq{Message: "boom"}},
		func() proto.Message { return &pb.EchoResp{} }, h, 3000)
	if invokeErr == nil || !strings.Contains(invokeErr.Error(), "provider exploded") {
		t.Fatalf("invoke err=%v want provider RST error", invokeErr)
	}
	if h.err == nil || !strings.Contains(h.err.Error(), "provider exploded") {
		t.Fatalf("handler err=%v want provider RST error", h.err)
	}
}
