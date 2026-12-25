package server

import (
	"context"
	"testing"
	"time"
)

// 未 Start 时应报 listener-not-bound：探针据此把还没起来的实例挡在流量外。
func TestReadinessBeforeStart(t *testing.T) {
	srv := New("127.0.0.1:0")
	r := srv.Readiness()
	if r.Ready || r.Listening {
		t.Fatalf("ready before start: %+v", r)
	}
	if got := r.Reason(); got != "listener-not-bound" {
		t.Fatalf("reason = %q, want listener-not-bound", got)
	}
	if srv.Ready() {
		t.Fatal("Ready() true before start")
	}
}

// Start 成功后 ready=true，Addr 是内核分配的实际端口。
func TestReadinessAfterStart(t *testing.T) {
	srv := New("127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()
	r := srv.Readiness()
	if !r.Ready || !r.Listening || r.Draining {
		t.Fatalf("unexpected readiness: %+v", r)
	}
	if r.Addr != srv.Addr() {
		t.Fatalf("addr = %q, want %q", r.Addr, srv.Addr())
	}
	if got := r.Reason(); got != "serving" {
		t.Fatalf("reason = %q, want serving", got)
	}
}

// 摘流瞬间就不能再 ready，否则探针会继续把新流量打进正在停机的实例。
func TestReadinessWhileDraining(t *testing.T) {
	srv := New("127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	srv.markDraining()
	r := srv.Readiness()
	if r.Ready {
		t.Fatalf("ready while draining: %+v", r)
	}
	if !r.Draining || r.Reason() != "draining" {
		t.Fatalf("drain state wrong: reason=%q %+v", r.Reason(), r)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	if srv.Ready() {
		t.Fatal("Ready() true after shutdown")
	}
}

