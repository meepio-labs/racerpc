package client

import (
	"errors"
	"sync"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/racetrace"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

const streamTraceServiceKey = "default/demo.EchoService:1.0.0"

// streamSpanRecord 记录一个 Span 的名字、标签和结束次数，用于断言"一条流一个 Span"。
type streamSpanRecord struct {
	name  string
	trace string
	tags  map[string]string
	ends  int
	err   error
}

// streamSpanTracer 同时实现 racetrace.Tracer 与 Tagger，模拟接入 APM 时接收语义标签。
type streamSpanTracer struct {
	mu    sync.Mutex
	spans []*streamSpanRecord
}

func (t *streamSpanTracer) StartSpan(name, traceID, spanID string) racetrace.Span {
	t.mu.Lock()
	rec := &streamSpanRecord{name: name, trace: traceID, tags: map[string]string{}}
	t.spans = append(t.spans, rec)
	t.mu.Unlock()
	return &streamTagSpan{rec: rec, tracer: t}
}

func (t *streamSpanTracer) records() []*streamSpanRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]*streamSpanRecord, len(t.spans))
	copy(out, t.spans)
	return out
}

type streamTagSpan struct {
	rec    *streamSpanRecord
	tracer *streamSpanTracer
}

func (s *streamTagSpan) Tag(key, value string) {
	s.tracer.mu.Lock()
	s.rec.tags[key] = value
	s.tracer.mu.Unlock()
}

func (s *streamTagSpan) End(err error) {
	s.tracer.mu.Lock()
	s.rec.ends++
	s.rec.err = err
	s.tracer.mu.Unlock()
}

func waitForSpanEnd(t *testing.T, tracer *streamSpanTracer, want int) []*streamSpanRecord {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		recs := tracer.records()
		ended := 0
		for _, rec := range recs {
			tracer.mu.Lock()
			ends := rec.ends
			tracer.mu.Unlock()
			if ends > 0 {
				ended++
			}
		}
		if ended >= want {
			return recs
		}
		if time.Now().After(deadline) {
			t.Fatalf("span not ended: got %d ended spans, want %d", ended, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func tagsOf(tracer *streamSpanTracer, rec *streamSpanRecord) map[string]string {
	tracer.mu.Lock()
	defer tracer.mu.Unlock()
	out := make(map[string]string, len(rec.tags))
	for k, v := range rec.tags {
		out[k] = v
	}
	return out
}

// server-streaming 正常关闭：Consumer 与 Provider 各一个 Span，数据帧只计数。
func TestStreamTracingCoversConsumerAndProvider(t *testing.T) {
	serverTracer := &streamSpanTracer{}
	clientTracer := &streamSpanTracer{}
	srv := server.New("127.0.0.1:0")
	srv.SetTracer(serverTracer)
	srv.RegisterStream(streamTraceServiceKey, "stream", &streamEchoHandler{})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	c, err := Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	c.SetTracer(clientTracer)

	handler := &collectHandler{onData: func(int, proto.Message) {}}
	if err := c.InvokeStream(streamTraceServiceKey, "stream",
		[]proto.Message{&pb.EchoReq{Message: "s"}},
		func() proto.Message { return &pb.EchoResp{} }, handler, 3000); err != nil {
		t.Fatalf("invoke stream: %v", err)
	}

	consumer := waitForSpanEnd(t, clientTracer, 1)
	if len(consumer) != 1 {
		t.Fatalf("consumer should open exactly one span per stream, got %d", len(consumer))
	}
	if consumer[0].name != streamTraceServiceKey+"#stream" {
		t.Fatalf("unexpected consumer span name: %q", consumer[0].name)
	}
	if consumer[0].ends != 1 {
		t.Fatalf("consumer span must end once, got %d", consumer[0].ends)
	}
	if consumer[0].err != nil {
		t.Fatalf("consumer span should end without error: %v", consumer[0].err)
	}
	ctags := tagsOf(clientTracer, consumer[0])
	if ctags["streamRole"] != "consumer" || ctags["stream"] != "true" {
		t.Fatalf("unexpected consumer tags: %v", ctags)
	}
	if ctags["streamDataFrames"] != "3" {
		t.Fatalf("consumer should count 3 data frames, got %q", ctags["streamDataFrames"])
	}

	provider := waitForSpanEnd(t, serverTracer, 1)
	if len(provider) != 1 {
		t.Fatalf("provider should open exactly one span per stream, got %d", len(provider))
	}
	ptags := tagsOf(serverTracer, provider[0])
	if ptags["streamRole"] != "provider" || ptags["stream"] != "true" {
		t.Fatalf("unexpected provider tags: %v", ptags)
	}
	if ptags["streamDataFrames"] != "3" {
		t.Fatalf("provider should count 3 sent data frames, got %q", ptags["streamDataFrames"])
	}
	if provider[0].err != nil {
		t.Fatalf("provider span should end without error: %v", provider[0].err)
	}
	if provider[0].trace != consumer[0].trace {
		t.Fatalf("provider should reuse consumer traceId, got %q vs %q",
			provider[0].trace, consumer[0].trace)
	}
}

// 未知方法被拒绝：回写 STREAM_RST 前必须留下一个以拒绝原因结束的短 Span。
func TestStreamTracingProviderRejectionEndsSpan(t *testing.T) {
	tracer := &streamSpanTracer{}
	srv := server.New("127.0.0.1:0")
	srv.SetTracer(tracer)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	c, err := Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	err = c.InvokeStream("default/com.example.Missing:1.0.0", "ghost", nil,
		func() proto.Message { return &pb.EchoResp{} },
		&collectHandler{onData: func(int, proto.Message) {}}, 3000)
	if err == nil {
		t.Fatal("expected stream open to be rejected")
	}

	recs := waitForSpanEnd(t, tracer, 1)
	if len(recs) != 1 {
		t.Fatalf("rejection should open exactly one span, got %d", len(recs))
	}
	tags := tagsOf(tracer, recs[0])
	if tags["stream"] != "true" || tags["streamRole"] != "provider" {
		t.Fatalf("unexpected rejection tags: %v", tags)
	}
	if tags["streamDataFrames"] != "0" {
		t.Fatalf("rejection span should have no data frames, got %q", tags["streamDataFrames"])
	}
	var rejected *racetrace.RejectedError
	if !errors.As(recs[0].err, &rejected) || rejected.Code != "BAD_REQUEST" {
		t.Fatalf("rejection span should end with RejectedError, got %v", recs[0].err)
	}
}

// 客户端主动 RST：两端 Span 都以取消原因结束，且只结束一次。
func TestStreamTracingBidiResetEndsSpans(t *testing.T) {
	serverTracer := &streamSpanTracer{}
	clientTracer := &streamSpanTracer{}
	srv := server.New("127.0.0.1:0")
	srv.SetTracer(serverTracer)
	srv.RegisterBidiStream(streamTraceServiceKey, "bidiEcho", &bidiEchoHandler{})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	c, err := Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	c.SetTracer(clientTracer)

	bs, err := c.InvokeBidiStream(streamTraceServiceKey, "bidiEcho", nil,
		func() proto.Message { return &pb.EchoResp{} }, 5000)
	if err != nil {
		t.Fatalf("invoke bidi: %v", err)
	}
	if err := bs.Send(&pb.EchoReq{Message: "m1"}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if _, err := bs.Recv(); err != nil {
		t.Fatalf("recv: %v", err)
	}
	if err := bs.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	consumer := waitForSpanEnd(t, clientTracer, 1)
	if len(consumer) != 1 || consumer[0].ends != 1 {
		t.Fatalf("consumer span should open and end once: %+v", consumer)
	}
	ctags := tagsOf(clientTracer, consumer[0])
	if ctags["streamRole"] != "consumer" || ctags["streamDataFrames"] != "1" {
		t.Fatalf("unexpected consumer tags: %v", ctags)
	}
	if consumer[0].err == nil {
		t.Fatal("consumer span should record the client-side reset")
	}

	provider := waitForSpanEnd(t, serverTracer, 1)
	if len(provider) != 1 || provider[0].ends != 1 {
		t.Fatalf("provider span should open and end once: %+v", provider)
	}
	if provider[0].err == nil {
		t.Fatal("provider span should record the client cancellation")
	}
}
