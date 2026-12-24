package client

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/racetrace"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// recordingTracer 记录 StartSpan/End 的调用参数，供断言使用。
type recordingTracer struct {
	mu     sync.Mutex
	names  []string
	traces []string
	spans  []string
	ends   []error
}

func (r *recordingTracer) StartSpan(name, traceID, spanID string) racetrace.Span {
	r.mu.Lock()
	r.names = append(r.names, name)
	r.traces = append(r.traces, traceID)
	r.spans = append(r.spans, spanID)
	r.mu.Unlock()
	return &recordingSpan{tracer: r}
}

func (r *recordingTracer) snapshot() (names, traces, spans []string, ends []error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.names...), append([]string{}, r.traces...),
		append([]string{}, r.spans...), append([]error{}, r.ends...)
}

type recordingSpan struct {
	tracer *recordingTracer
}

func (s *recordingSpan) End(err error) {
	s.tracer.mu.Lock()
	s.tracer.ends = append(s.tracer.ends, err)
	s.tracer.mu.Unlock()
}

// providerSeen 保存 handler 里读到的调用上下文，跨 goroutine 读写需加锁。
type providerSeen struct {
	mu     sync.Mutex
	values map[string]string
}

func (p *providerSeen) set(key, value string) {
	p.mu.Lock()
	p.values[key] = value
	p.mu.Unlock()
}

func (p *providerSeen) get(key string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.values[key]
}

func newSeen() *providerSeen { return &providerSeen{values: map[string]string{}} }

// startTracingServer 注册一个记录调用上下文的回显服务端，返回其地址。
func startTracingServer(t *testing.T, seen *providerSeen, fail bool) string {
	t.Helper()
	srv := server.New("127.0.0.1:0")
	srv.RegisterWithContext("default/demo.EchoService:1.0.0", "echo",
		func(ctx context.Context, paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			call, _ := rpccontext.From(ctx)
			seen.set("traceId", call.TraceID)
			seen.set("spanId", call.SpanID)
			if fail {
				return nil, errors.New("handler boom")
			}
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage(), From: "go-server"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(srv.Stop)
	_, port, _ := net.SplitHostPort(srv.Addr())
	return "127.0.0.1:" + port
}

func TestClientTracingCreatesAndPropagatesIDs(t *testing.T) {
	seen := newSeen()
	addr := startTracingServer(t, seen, false)
	tracer := &recordingTracer{}
	cli, err := DialWithConfig(addr, Config{Tracer: tracer})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	var resp pb.EchoResp
	if err := cli.Call("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "trace"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}

	names, traces, spans, ends := tracer.snapshot()
	if len(names) != 1 || names[0] != "default/demo.EchoService:1.0.0#echo" {
		t.Fatalf("unexpected span names: %v", names)
	}
	if len(traces[0]) != 32 || len(spans[0]) != 16 {
		t.Fatalf("unexpected id shape: trace=%q span=%q", traces[0], spans[0])
	}
	if len(ends) != 1 || ends[0] != nil {
		t.Fatalf("span should end without error: %v", ends)
	}
	// traceId/spanId 跨端一致：provider 沿用上游写入的值。
	if seen.get("traceId") != traces[0] {
		t.Fatalf("provider trace mismatch: seen=%q client=%q", seen.get("traceId"), traces[0])
	}
	if got := seen.get("spanId"); got != spans[0] {
		t.Fatalf("provider should keep upstream span: got=%q client=%q", got, spans[0])
	}
}

func TestClientTracingKeepsUpstreamIDs(t *testing.T) {
	seen := newSeen()
	addr := startTracingServer(t, seen, false)
	tracer := &recordingTracer{}
	cli, err := DialWithConfig(addr, Config{Tracer: tracer})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	ctx := rpccontext.WithTrace(context.Background(), "upstream-trace", "upstream-span")
	var resp pb.EchoResp
	if err := cli.CallCtx(ctx, "default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "trace"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	_, traces, spans, _ := tracer.snapshot()
	if traces[0] != "upstream-trace" || spans[0] != "upstream-span" {
		t.Fatalf("upstream ids not reused: trace=%q span=%q", traces[0], spans[0])
	}
	if seen.get("traceId") != "upstream-trace" {
		t.Fatalf("provider did not receive upstream trace: %q", seen.get("traceId"))
	}
}

func TestClientTracingRecordsCallError(t *testing.T) {
	seen := newSeen()
	addr := startTracingServer(t, seen, true)
	tracer := &recordingTracer{}
	cli, err := DialWithConfig(addr, Config{Tracer: tracer})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	var resp pb.EchoResp
	err = cli.Call("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "trace"}}, &resp)
	if err == nil {
		t.Fatal("expected handler error")
	}
	_, _, _, ends := tracer.snapshot()
	if len(ends) != 1 || ends[0] == nil {
		t.Fatalf("span should record the call error: %v", ends)
	}
}

func TestClientWithoutTracerStillPropagatesTraceID(t *testing.T) {
	seen := newSeen()
	addr := startTracingServer(t, seen, false)
	cli, err := Dial(addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	var resp pb.EchoResp
	if err := cli.Call("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "trace"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	// 未接 APM 时框架仍生成 traceId，下游据此可继续串联。
	if len(seen.get("traceId")) != 32 {
		t.Fatalf("provider should receive generated traceId: %q", seen.get("traceId"))
	}
}
