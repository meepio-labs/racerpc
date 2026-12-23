package server

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/registry"
)

func TestPublishRegistersActualPortAndUnregistersOnShutdown(t *testing.T) {
	reg := registry.NewStaticRegistry()
	srv := New("127.0.0.1:0")
	srv.Publish(reg, registry.InstanceInfo{ServiceKey: "default/demo.Echo:1.0.0"})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}

	_, wantPort, err := net.SplitHostPort(srv.Addr())
	if err != nil {
		t.Fatalf("split addr: %v", err)
	}
	instances := reg.List("default/demo.Echo:1.0.0")
	if len(instances) != 1 {
		t.Fatalf("want 1 registered instance, got %v", instances)
	}
	got := instances[0]
	if got.Host != "127.0.0.1" {
		t.Fatalf("want listener host, got %q", got.Host)
	}
	if got.Address() != "127.0.0.1:"+wantPort {
		t.Fatalf("want actual listen port %s, got %s", wantPort, got.Address())
	}
	if got.TransportType != "native" {
		t.Fatalf("want native transport type, got %q", got.TransportType)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !srv.Shutdown(ctx) {
		t.Fatal("shutdown reported in-flight work did not drain")
	}
	if left := reg.List("default/demo.Echo:1.0.0"); len(left) != 0 {
		t.Fatalf("instance still registered after shutdown: %v", left)
	}
}

func TestStartFailsAndClosesListenerWhenRegisterFails(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.Publish(&failingRegistry{err: errors.New("nacos down")},
		registry.InstanceInfo{ServiceKey: "default/demo.Echo:1.0.0"})

	if err := srv.Start(); err == nil {
		t.Fatal("expected Start to fail when registration fails")
	}
	conn, err := net.DialTimeout("tcp", srv.Addr(), 300*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		t.Fatal("listener must be closed after a failed registration")
	}
}

func TestPublishReplacesWildcardListenHost(t *testing.T) {
	reg := registry.NewStaticRegistry()
	srv := New("0.0.0.0:0")
	srv.Publish(reg, registry.InstanceInfo{ServiceKey: "default/demo.Echo:1.0.0"})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	instances := reg.List("default/demo.Echo:1.0.0")
	if len(instances) != 1 {
		t.Fatalf("want 1 registered instance, got %v", instances)
	}
	if host := instances[0].Host; host == "" || host == "0.0.0.0" || host == "::" {
		t.Fatalf("wildcard listen host leaked into the registry: %q", host)
	}
}

func TestStopUnregistersPublishedInstance(t *testing.T) {
	reg := registry.NewStaticRegistry()
	srv := New("127.0.0.1:0")
	srv.Publish(reg, registry.InstanceInfo{ServiceKey: "default/demo.Echo:1.0.0"})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	srv.Stop()
	if left := reg.List("default/demo.Echo:1.0.0"); len(left) != 0 {
		t.Fatalf("instance still registered after stop: %v", left)
	}
	srv.Stop() // 幂等
}

// failingRegistry 只覆盖 Register，其余方法沿用嵌入接口（调用即 panic，用例不会走到）。
type failingRegistry struct {
	registry.Registry
	err error
}

func (r *failingRegistry) Register(registry.InstanceInfo, registry.RegisterOptions) error {
	return r.err
}
