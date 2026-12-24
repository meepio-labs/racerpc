package registry

import (
	"sync"
	"testing"
	"time"
)

func TestStaticRegisterAndList(t *testing.T) {
	r := NewStaticRegistry()
	defer r.Close()
	inst := InstanceInfo{ServiceKey: "svc", Host: "127.0.0.1", Port: 8080, Weight: 1}
	if err := r.Register(inst, DefaultRegisterOptions()); err != nil {
		t.Fatalf("register: %v", err)
	}
	list := r.List("svc")
	if len(list) != 1 {
		t.Fatalf("expect 1 instance, got %d", len(list))
	}
	if list[0].Address() != "127.0.0.1:8080" {
		t.Fatalf("unexpected address %s", list[0].Address())
	}
}

func TestStaticDedupOnRegister(t *testing.T) {
	r := NewStaticRegistry()
	defer r.Close()
	inst := InstanceInfo{ServiceKey: "svc", Host: "127.0.0.1", Port: 8080}
	_ = r.Register(inst, DefaultRegisterOptions())
	_ = r.Register(inst, DefaultRegisterOptions())
	if got := len(r.List("svc")); got != 1 {
		t.Fatalf("expect dedup to 1, got %d", got)
	}
}

func TestStaticUnregister(t *testing.T) {
	r := NewStaticRegistry()
	defer r.Close()
	inst := InstanceInfo{ServiceKey: "svc", Host: "127.0.0.1", Port: 8080}
	_ = r.Register(inst, DefaultRegisterOptions())
	_ = r.Unregister(inst)
	if got := len(r.List("svc")); got != 0 {
		t.Fatalf("expect 0 after unregister, got %d", got)
	}
}

func TestStaticListFallbackEmpty(t *testing.T) {
	r := NewStaticRegistry()
	defer r.Close()
	list := r.List("not-exist")
	if list == nil || len(list) != 0 {
		t.Fatalf("expect non-nil empty slice, got %v", list)
	}
}

func TestStaticSubscribeNotify(t *testing.T) {
	r := NewStaticRegistry()
	defer r.Close()

	var (
		mu       sync.Mutex
		notified [][]InstanceInfo
	)
	listener := func(serviceKey string, instances []InstanceInfo) {
		mu.Lock()
		defer mu.Unlock()
		notified = append(notified, copyInstances(instances))
	}

	// 订阅时无实例，不应回调
	_ = r.Subscribe("svc", SubscribeOptions{AP}, listener)

	// 注册触发通知
	_ = r.Register(InstanceInfo{ServiceKey: "svc", Host: "h1", Port: 1}, DefaultRegisterOptions())
	_ = r.Register(InstanceInfo{ServiceKey: "svc", Host: "h2", Port: 2}, DefaultRegisterOptions())

	mu.Lock()
	defer mu.Unlock()
	// 应收到 2 次通知（每次 register 一次）
	if len(notified) != 2 {
		t.Fatalf("expect 2 notifications, got %d", len(notified))
	}
	if len(notified[0]) != 1 || notified[0][0].Host != "h1" {
		t.Fatalf("first notify wrong: %v", notified[0])
	}
	if len(notified[1]) != 2 {
		t.Fatalf("second notify should have 2 instances: %v", notified[1])
	}
}

func TestStaticSubscribeExistingNotify(t *testing.T) {
	r := NewStaticRegistry()
	defer r.Close()
	// 先注册再订阅，订阅时应立即收到当前实例
	_ = r.Register(InstanceInfo{ServiceKey: "svc", Host: "h1", Port: 1}, DefaultRegisterOptions())

	var (
		mu       sync.Mutex
		received []InstanceInfo
	)
	_ = r.Subscribe("svc", SubscribeOptions{AP}, func(serviceKey string, instances []InstanceInfo) {
		mu.Lock()
		defer mu.Unlock()
		received = copyInstances(instances)
	})

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0].Host != "h1" {
		t.Fatalf("expect immediate notify of existing 1 instance, got %v", received)
	}
}

func TestStaticMultipleSubscribersAndPreciseUnsubscribe(t *testing.T) {
	r := NewStaticRegistry()
	defer r.Close()

	first := make(chan int, 8)
	second := make(chan int, 8)
	firstSub, err := r.SubscribeWithHandle("svc", SubscribeOptions{AP},
		func(_ string, instances []InstanceInfo) { first <- len(instances) })
	if err != nil {
		t.Fatalf("first subscribe: %v", err)
	}
	secondSub, err := r.SubscribeWithHandle("svc", SubscribeOptions{AP},
		func(_ string, instances []InstanceInfo) { second <- len(instances) })
	if err != nil {
		t.Fatalf("second subscribe: %v", err)
	}

	_ = r.Register(InstanceInfo{ServiceKey: "svc", Host: "h1", Port: 1}, DefaultRegisterOptions())
	if got := <-first; got != 1 {
		t.Fatalf("first listener got %d instances, want 1", got)
	}
	if got := <-second; got != 1 {
		t.Fatalf("second listener got %d instances, want 1", got)
	}

	// 只退订第一个监听器，第二个仍然收到后续变更。
	firstSub.Unsubscribe()
	_ = r.Register(InstanceInfo{ServiceKey: "svc", Host: "h2", Port: 2}, DefaultRegisterOptions())
	if got := <-second; got != 2 {
		t.Fatalf("second listener got %d instances after first unsubscribe, want 2", got)
	}
	select {
	case got := <-first:
		t.Fatalf("unsubscribed listener still notified with %d instances", got)
	case <-time.After(100 * time.Millisecond):
	}

	// 最后一个监听器移除后整组释放。
	secondSub.Unsubscribe()
	_ = r.Register(InstanceInfo{ServiceKey: "svc", Host: "h3", Port: 3}, DefaultRegisterOptions())
	select {
	case got := <-second:
		t.Fatalf("last listener still notified after unsubscribe: %d", got)
	case <-time.After(100 * time.Millisecond):
	}
}
