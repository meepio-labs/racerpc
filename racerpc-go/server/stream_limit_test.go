package server

import (
	"context"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"google.golang.org/protobuf/proto"
)

// 流式请求同样占用服务/方法配额与全局 inflight：
// 长流只耗自己的配额，同进程 unary 快接口仍可服务，流结束立即归还。

type gatedStreamHandler struct {
	gate    chan struct{}
	started chan struct{}
}

func (h *gatedStreamHandler) Handle(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error {
	select {
	case h.started <- struct{}{}:
	default:
	}
	<-h.gate
	if err := sender.Send(&pb.EchoResp{Message: "stream-done"}); err != nil {
		return err
	}
	return sender.Close()
}

// recordingStreamHandler 记录 RST 错误：Go 客户端既通过 OnError 回调交付流错误，
// 也把同一个错误作为 InvokeStream 的返回值。
type recordingStreamHandler struct{ err error }

func (h *recordingStreamHandler) OnData(seq int, msg proto.Message) {}
func (h *recordingStreamHandler) OnComplete()                       {}
func (h *recordingStreamHandler) OnError(err error)                 { h.err = err }

func invokeGatedStream(c *client.Client, h client.StreamHandler) error {
	return c.InvokeStream(inflightServiceKey, "stream",
		[]proto.Message{&pb.EchoReq{Message: "s"}},
		func() proto.Message { return &pb.EchoResp{} },
		h, 5000)
}

// 1. 方法级配额被长流占满时，第二个流收到 LIMIT，同服务的 unary fast 不受影响。
func TestStreamMethodInflightIsolation(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMethodMaxInflight(inflightServiceKey, "stream", 1)
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	srv.RegisterStream(inflightServiceKey, "stream", &gatedStreamHandler{gate: gate, started: started})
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

	firstDone := make(chan error, 1)
	first := &recordingStreamHandler{}
	go func() { firstDone <- invokeGatedStream(c, first) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("stream handler never started")
	}

	second := &recordingStreamHandler{}
	if err := invokeGatedStream(c, second); err == nil {
		t.Fatal("second stream should fail with LIMIT (method cap=1)")
	} else if !containsAny(err.Error(), "server busy", "LIMIT") {
		t.Fatalf("second stream err=%v want LIMIT (method cap=1)", err)
	}
	if second.err == nil || !containsAny(second.err.Error(), "server busy", "LIMIT") {
		t.Fatalf("second stream err=%v want LIMIT (method cap=1)", second.err)
	}

	fastDone := make(chan error, 1)
	go func() {
		var resp pb.EchoResp
		fastDone <- c.Call(inflightServiceKey, "fast",
			[]proto.Message{&pb.EchoReq{Message: "f"}}, &resp)
	}()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatalf("fast call rejected while stream saturated: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("fast call blocked by saturated stream method")
	}

	gateClosed = true
	close(gate)
	if err := <-firstDone; err != nil {
		t.Fatalf("first stream: %v", err)
	}
	if first.err != nil {
		t.Fatalf("first stream rejected: %v", first.err)
	}
	if got := methodLimitCount(srv, inflightServiceKey, "stream"); got != 0 {
		t.Fatalf("method inflight leaked after stream close: %d", got)
	}
}

// 2. 流计入全局 inflight：上限为 1 时，打开中的流会挡住 unary，结束后立即放行。
func TestStreamCountsTowardGlobalInflight(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetMaxInflight(1)
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	srv.RegisterStream(inflightServiceKey, "stream", &gatedStreamHandler{gate: gate, started: started})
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

	streamDone := make(chan error, 1)
	stream := &recordingStreamHandler{}
	go func() { streamDone <- invokeGatedStream(c, stream) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("stream handler never started")
	}
	if got := srv.InFlight(); got != 1 {
		t.Fatalf("inflight=%d want 1 while stream open", got)
	}

	var resp pb.EchoResp
	err = c.Call(inflightServiceKey, "fast", []proto.Message{&pb.EchoReq{Message: "f"}}, &resp)
	if err == nil || !containsAny(err.Error(), "server busy", "LIMIT") {
		t.Fatalf("unary err=%v want LIMIT while stream holds the only slot", err)
	}

	gateClosed = true
	close(gate)
	if err := <-streamDone; err != nil {
		t.Fatalf("stream: %v", err)
	}
	if stream.err != nil {
		t.Fatalf("stream rejected: %v", stream.err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for srv.InFlight() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := srv.InFlight(); got != 0 {
		t.Fatalf("inflight=%d want 0 after stream close", got)
	}
	if err := c.Call(inflightServiceKey, "fast", []proto.Message{&pb.EchoReq{Message: "f"}}, &resp); err != nil {
		t.Fatalf("unary after stream close: %v", err)
	}
}
