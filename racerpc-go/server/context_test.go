package server

import (
	"context"
	"testing"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"google.golang.org/protobuf/proto"
)

const contextServiceKey = "default/demo.ContextService:1.0.0"

// TestUnaryContextPropagation 验证 ctx 里的 traceId/spanId/grayTag/tenantId
// 与自定义 metadata 都能被 Provider handler 读到。
func TestUnaryContextPropagation(t *testing.T) {
	srv := New("127.0.0.1:0")
	got := make(chan rpccontext.Context, 1)
	srv.RegisterWithContext(contextServiceKey, "echo",
		func(ctx context.Context, paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			c, _ := rpccontext.From(ctx)
			got <- c
			return &pb.EchoResp{Message: "ok"}, nil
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

	ctx := rpccontext.WithMetadata(context.Background(), map[string]string{
		rpccontext.TraceIDKey:  "trace-1",
		rpccontext.SpanIDKey:   "span-1",
		rpccontext.GrayTagKey:  "gray-a",
		rpccontext.TenantIDKey: "tenant-9",
		"bizChannel":           "app",
	})
	var resp pb.EchoResp
	if err := c.CallCtx(ctx, contextServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}

	read := <-got
	if read.TraceID != "trace-1" || read.SpanID != "span-1" ||
		read.GrayTag != "gray-a" || read.TenantID != "tenant-9" {
		t.Fatalf("first-class context = %+v", read)
	}
	if read.Metadata["bizChannel"] != "app" {
		t.Fatalf("custom metadata lost: %+v", read.Metadata)
	}
	if read.ServiceKey != contextServiceKey || read.MethodName != "echo" {
		t.Fatalf("route keys = %q#%q", read.ServiceKey, read.MethodName)
	}
}

// TestTrustedCallerOverridesSpoofedCaller 验证认证通过后 handler 读到的是
// 认证器返回的 principal，而不是调用方在 attachments 里自报的 caller。
func TestTrustedCallerOverridesSpoofedCaller(t *testing.T) {
	srv := New("127.0.0.1:0")
	got := make(chan string, 1)
	srv.RegisterWithContext(contextServiceKey, "echo",
		func(ctx context.Context, paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			c, _ := rpccontext.From(ctx)
			got <- c.Caller
			return &pb.EchoResp{Message: "ok"}, nil
		})
	srv.SetAuthenticator(StaticTokenAuthenticator(map[string]string{"token-a": "alice"}))
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	c, err := client.DialWithConfig(srv.Addr(), client.Config{
		Metadata: map[string]string{"authToken": "token-a", "caller": "mallory"},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	var resp pb.EchoResp
	if err := c.Call(contextServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	if caller := <-got; caller != "alice" {
		t.Fatalf("caller = %q, want alice", caller)
	}
}

// contextStreamHandler 实现 StreamHandlerWithContext，记录 STREAM_OPEN 透传的 traceId。
type contextStreamHandler struct {
	got chan rpccontext.Context
}

func (h *contextStreamHandler) Handle(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error {
	return h.HandleWithContext(context.Background(), paramTypes, paramBytes, sender)
}

func (h *contextStreamHandler) HandleWithContext(ctx context.Context, paramTypes []string,
	paramBytes [][]byte, sender *StreamSender) error {
	c, _ := rpccontext.From(ctx)
	h.got <- c
	if err := sender.Send(&pb.EchoResp{Message: "s-1"}); err != nil {
		return err
	}
	return sender.Close()
}

// TestStreamContextPropagation 验证 server-streaming 的 STREAM_OPEN attachments 也透传上下文。
func TestStreamContextPropagation(t *testing.T) {
	srv := New("127.0.0.1:0")
	h := &contextStreamHandler{got: make(chan rpccontext.Context, 1)}
	srv.RegisterStream(contextServiceKey, "stream", h)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	ctx := rpccontext.WithTrace(context.Background(), "stream-trace", "stream-span")
	var data []string
	sh := &contextCollector{onData: func(_ int, m proto.Message) {
		data = append(data, m.(*pb.EchoResp).GetMessage())
	}}
	if err := c.InvokeStreamCtx(ctx, contextServiceKey, "stream",
		[]proto.Message{&pb.EchoReq{Message: "s"}},
		func() proto.Message { return &pb.EchoResp{} }, sh, 3000); err != nil {
		t.Fatalf("invoke stream: %v", err)
	}
	if len(data) != 1 || data[0] != "s-1" {
		t.Fatalf("stream data = %v", data)
	}
	read := <-h.got
	if read.TraceID != "stream-trace" || read.SpanID != "stream-span" {
		t.Fatalf("stream context = %+v", read)
	}
}

// contextCollector 是 client.StreamHandler 的最小实现。
type contextCollector struct {
	onData func(seq int, m proto.Message)
}

func (c *contextCollector) OnData(seq int, m proto.Message) { c.onData(seq, m) }
func (c *contextCollector) OnComplete()                     {}
func (c *contextCollector) OnError(err error)               {}

// contextBidiHandler 实现 BidiStreamHandlerWithContext，收到一条即回一条并结束。
type contextBidiHandler struct {
	got chan rpccontext.Context
}

func (h *contextBidiHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (h *contextBidiHandler) Handle(recv *BidiReceiver, sender *StreamSender) error {
	return h.HandleWithContext(context.Background(), recv, sender)
}

func (h *contextBidiHandler) HandleWithContext(ctx context.Context, recv *BidiReceiver,
	sender *StreamSender) error {
	c, _ := rpccontext.From(ctx)
	h.got <- c
	msg, err := recv.Recv()
	if err != nil {
		return err
	}
	if err := sender.Send(&pb.EchoResp{Message: msg.(*pb.EchoReq).GetMessage() + "-echo"}); err != nil {
		return err
	}
	return sender.Close()
}

// TestBidiContextPropagation 验证 bidi/client-streaming 的 STREAM_OPEN 上下文透传。
func TestBidiContextPropagation(t *testing.T) {
	srv := New("127.0.0.1:0")
	h := &contextBidiHandler{got: make(chan rpccontext.Context, 1)}
	srv.RegisterBidiStream(contextServiceKey, "bidi", h)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	ctx := rpccontext.WithTenant(context.Background(), "tenant-bidi", "gray-b")
	bs, err := c.InvokeBidiStreamCtx(ctx, contextServiceKey, "bidi", nil,
		func() proto.Message { return &pb.EchoResp{} }, 5000)
	if err != nil {
		t.Fatalf("invoke bidi: %v", err)
	}
	if err := bs.Send(&pb.EchoReq{Message: "m1"}); err != nil {
		t.Fatalf("send: %v", err)
	}
	resp, err := bs.Recv()
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	if got := resp.(*pb.EchoResp).GetMessage(); got != "m1-echo" {
		t.Fatalf("resp = %q", got)
	}
	read := <-h.got
	if read.TenantID != "tenant-bidi" || read.GrayTag != "gray-b" {
		t.Fatalf("bidi context = %+v", read)
	}
}
