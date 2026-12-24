package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/metrics"
	"google.golang.org/protobuf/proto"
)

const rateLimitConsistencyService = "default/ratelimit.Metrics:1.0.0"

// methodKeyedLimiter 每个限流键只放行一次，并记录 Server 实际传入的键。
// 两个方法分别首次放行，可以验证限流键确实包含方法名。
type methodKeyedLimiter struct {
	mu   sync.Mutex
	used map[string]bool
	keys map[string]int
}

func newMethodKeyedLimiter() *methodKeyedLimiter {
	return &methodKeyedLimiter{used: make(map[string]bool), keys: make(map[string]int)}
}

func (l *methodKeyedLimiter) TryAcquire(key string, permits int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.keys[key] += permits
	if l.used[key] {
		return false
	}
	l.used[key] = true
	return true
}

func (l *methodKeyedLimiter) count(key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.keys[key]
}

type metricsStreamHandlerFunc func(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error

func (f metricsStreamHandlerFunc) Handle(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error {
	return f(paramTypes, paramBytes, sender)
}

type metricsStreamConsumer struct {
	done chan error
}

func newMetricsStreamConsumer() *metricsStreamConsumer {
	return &metricsStreamConsumer{done: make(chan error, 1)}
}

func (h *metricsStreamConsumer) OnData(sequence int, data proto.Message) {}
func (h *metricsStreamConsumer) OnComplete()                             { h.done <- nil }
func (h *metricsStreamConsumer) OnError(err error)                       { h.done <- err }

func rateLimitMetricValue(t *testing.T, service, result string) float64 {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, req)
	serviceLabel := `service="` + service + `"`
	resultLabel := `result="` + result + `"`
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "rpc_governance_ratelimit_total{") ||
			!strings.Contains(line, serviceLabel) ||
			!strings.Contains(line, resultLabel) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("unexpected ratelimit metric line: %q", line)
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			t.Fatalf("parse ratelimit metric %q: %v", line, err)
		}
		return value
	}
	return 0
}

func TestRateLimitAdmissionCoversUnaryAndStream(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.Register(rateLimitConsistencyService, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			return &pb.EchoResp{Message: "unary-ok"}, nil
		})
	srv.RegisterStream(rateLimitConsistencyService, "events",
		metricsStreamHandlerFunc(func(_ []string, _ [][]byte, sender *StreamSender) error {
			if err := sender.Send(&pb.EchoResp{Message: "stream-ok"}); err != nil {
				return err
			}
			return sender.Close()
		}))

	limiter := newMethodKeyedLimiter()
	srv.SetRateLimiter(limiter)
	srv.SetRateLimitKeyResolver(func(serviceKey, methodName string) string {
		return serviceKey + "#" + methodName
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

	var first pb.EchoResp
	if err := c.Call(rateLimitConsistencyService, "echo",
		[]proto.Message{&pb.EchoReq{Message: "first"}}, &first); err != nil {
		t.Fatalf("first unary call: %v", err)
	}
	var denied pb.EchoResp
	err = c.Call(rateLimitConsistencyService, "echo",
		[]proto.Message{&pb.EchoReq{Message: "second"}}, &denied)
	if err == nil || !strings.Contains(err.Error(), "LIMIT") {
		t.Fatalf("second unary call should be limited, got %v", err)
	}

	firstStream := newMetricsStreamConsumer()
	if err := c.InvokeStream(rateLimitConsistencyService, "events",
		[]proto.Message{&pb.EchoReq{Message: "first"}},
		func() proto.Message { return &pb.EchoResp{} }, firstStream, 2000); err != nil {
		t.Fatalf("first stream open: %v", err)
	}
	if err := <-firstStream.done; err != nil {
		t.Fatalf("first stream should be allowed: %v", err)
	}

	secondStream := newMetricsStreamConsumer()
	// 被限流的流在 STREAM_OPEN 阶段就被拒：InvokeStream 直接返回 LIMIT，
	// 同一错误也会通过 handler.OnError 交付，两条路径取其一即可。
	err = c.InvokeStream(rateLimitConsistencyService, "events",
		[]proto.Message{&pb.EchoReq{Message: "second"}},
		func() proto.Message { return &pb.EchoResp{} }, secondStream, 2000)
	if err == nil {
		err = <-secondStream.done
	}
	if err == nil || !strings.Contains(err.Error(), "LIMIT") {
		t.Fatalf("second stream should be limited, got %v", err)
	}

	for _, method := range []string{"echo", "events"} {
		key := rateLimitConsistencyService + "#" + method
		if got := limiter.count(key); got != 2 {
			t.Fatalf("limiter key %q used %d times, want 2", key, got)
		}
	}
	if got := rateLimitMetricValue(t, rateLimitConsistencyService, "allow"); got != 2 {
		t.Fatalf("allow metric=%v, want 2", got)
	}
	if got := rateLimitMetricValue(t, rateLimitConsistencyService, "limit"); got != 2 {
		t.Fatalf("limit metric=%v, want 2", got)
	}
}
