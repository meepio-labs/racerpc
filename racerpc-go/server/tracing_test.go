package server

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/racetrace"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"google.golang.org/protobuf/proto"
)

type serverTracer struct {
	mu     sync.Mutex
	names  []string
	traces []string
	spans  []string
	ends   []error
}

func (s *serverTracer) StartSpan(name, traceID, spanID string) racetrace.Span {
	s.mu.Lock()
	s.names = append(s.names, name)
	s.traces = append(s.traces, traceID)
	s.spans = append(s.spans, spanID)
	s.mu.Unlock()
	return &serverSpan{tracer: s}
}

func (s *serverTracer) snapshot() (names, traces []string, ends []error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.names...), append([]string{}, s.traces...),
		append([]error{}, s.ends...)
}

type serverSpan struct{ tracer *serverTracer }

func (s *serverSpan) End(err error) {
	s.tracer.mu.Lock()
	s.tracer.ends = append(s.tracer.ends, err)
	s.tracer.mu.Unlock()
}

func TestServerTracingSpanCoversHandler(t *testing.T) {
	tracer := &serverTracer{}
	srv := New("127.0.0.1:0")
	srv.SetTracer(tracer)
	srv.RegisterWithContext(inflightServiceKey, "echo",
		func(ctx context.Context, paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			call, _ := rpccontext.From(ctx)
			if call.TraceID != "trace-from-upstream" {
				return nil, errors.New("handler saw wrong traceId: " + call.TraceID)
			}
			if call.SpanID != "span-from-upstream" {
				return nil, errors.New("handler saw wrong spanId: " + call.SpanID)
			}
			return &pb.EchoResp{Message: "ok"}, nil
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

	ctx := rpccontext.WithTrace(context.Background(), "trace-from-upstream", "span-from-upstream")
	var resp pb.EchoResp
	if err := c.CallCtx(ctx, inflightServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "x"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	names, traces, ends := tracer.snapshot()
	if len(names) != 1 || names[0] != inflightServiceKey+"#echo" {
		t.Fatalf("unexpected span names: %v", names)
	}
	if traces[0] != "trace-from-upstream" {
		t.Fatalf("server should reuse upstream traceId, got %q", traces[0])
	}
	if len(ends) != 1 || ends[0] != nil {
		t.Fatalf("handler span should end cleanly: %v", ends)
	}
}

func TestServerTracingRejectedRequestEndsSpan(t *testing.T) {
	tracer := &serverTracer{}
	srv := New("127.0.0.1:0")
	srv.SetTracer(tracer)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	var resp pb.EchoResp
	err = c.Call(inflightServiceKey, "missing",
		[]proto.Message{&pb.EchoReq{Message: "x"}}, &resp)
	if err == nil {
		t.Fatal("expected BAD_REQUEST for unknown method")
	}
	_, _, ends := tracer.snapshot()
	// 未进入 handler 的拒绝也要结束 span，并且标记为失败。
	if len(ends) != 1 || ends[0] == nil {
		t.Fatalf("rejected request should end span with error: %v", ends)
	}
}
