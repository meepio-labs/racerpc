package client

import (
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/registry"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

const clusterServiceKey = "default/demo.EchoService:1.0.0"

// spyRegistry 记录退订调用，用于验证 ClusterClient 关闭时会回收自己发起的订阅。
type spyRegistry struct {
	*registry.StaticRegistry
	unsubscribed []string
}

func (s *spyRegistry) Unsubscribe(serviceKey string) {
	s.unsubscribed = append(s.unsubscribed, serviceKey)
	s.StaticRegistry.Unsubscribe(serviceKey)
}

func (s *spyRegistry) SubscribeWithHandle(serviceKey string, opts registry.SubscribeOptions,
	listener registry.NotifyListener) (registry.Subscription, error) {
	handle, err := s.StaticRegistry.SubscribeWithHandle(serviceKey, opts, listener)
	if err != nil {
		return nil, err
	}
	return &spySubscription{inner: handle, spy: s, serviceKey: serviceKey}, nil
}

type spySubscription struct {
	inner      registry.Subscription
	spy        *spyRegistry
	serviceKey string
}

func (s *spySubscription) Unsubscribe() {
	s.spy.unsubscribed = append(s.spy.unsubscribed, s.serviceKey)
	s.inner.Unsubscribe()
}

// 关闭后注册中心在途推送不能把连接重新建回来，并且本客户端发起的订阅必须退订。
func TestClusterClientCloseUnsubscribesAndIgnoresLateUpdates(t *testing.T) {
	reg := &spyRegistry{StaticRegistry: registry.NewStaticRegistry()}
	c := NewClusterClient(reg)
	if err := c.Subscribe(clusterServiceKey); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	c.Close()

	if len(reg.unsubscribed) != 1 || reg.unsubscribed[0] != clusterServiceKey {
		t.Fatalf("unsubscribed = %v, want [%s]", reg.unsubscribed, clusterServiceKey)
	}

	// 关闭后的推送：既不能建连，也不能把服务键重新加回订阅表
	_ = reg.Register(registry.InstanceInfo{ServiceKey: clusterServiceKey, Host: "127.0.0.1", Port: 1},
		registry.RegisterOptions{ConsistencyLevel: registry.AP})
	c.mu.RLock()
	pool := len(c.pools[clusterServiceKey])
	subscribed := len(c.subscriptions)
	c.mu.RUnlock()
	if pool != 0 {
		t.Fatalf("pool rebuilt after close: %d endpoints", pool)
	}
	if subscribed != 0 {
		t.Fatalf("subscriptions rebuilt after close: %d", subscribed)
	}
	if err := c.Call(clusterServiceKey, "echo", nil, nil); err == nil {
		t.Fatal("call after close should fail")
	}
}

// 重复关闭必须幂等，订阅表只回收一次。
func TestClusterClientCloseIsIdempotent(t *testing.T) {
	reg := &spyRegistry{StaticRegistry: registry.NewStaticRegistry()}
	c := NewClusterClient(reg)
	if err := c.Subscribe(clusterServiceKey); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	c.Close()
	c.Close()
	if len(reg.unsubscribed) != 1 {
		t.Fatalf("unsubscribed %d times, want 1", len(reg.unsubscribed))
	}
}

// 验证 ClusterClient 通过 StaticRegistry 发现实例并轮询调用。
func TestClusterClientRoundRobin(t *testing.T) {
	h1 := func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
		req := &pb.EchoReq{}
		_ = proto.Unmarshal(paramBytes[0], req)
		return &pb.EchoResp{Message: req.GetMessage(), From: "s1"}, nil
	}
	h2 := func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
		req := &pb.EchoReq{}
		_ = proto.Unmarshal(paramBytes[0], req)
		return &pb.EchoResp{Message: req.GetMessage(), From: "s2"}, nil
	}
	s1 := server.New("127.0.0.1:0")
	s1.Register(clusterServiceKey, "echo", h1)
	if err := s1.Start(); err != nil {
		t.Fatalf("start s1: %v", err)
	}
	defer s1.Stop()
	s2 := server.New("127.0.0.1:0")
	s2.Register(clusterServiceKey, "echo", h2)
	if err := s2.Start(); err != nil {
		t.Fatalf("start s2: %v", err)
	}
	defer s2.Stop()

	p1 := portOf(s1.Addr())
	p2 := portOf(s2.Addr())

	reg := registry.NewStaticRegistry()
	defer reg.Close()
	inst1 := registry.InstanceInfo{ServiceKey: clusterServiceKey, Host: "127.0.0.1", Port: p1}
	inst2 := registry.InstanceInfo{ServiceKey: clusterServiceKey, Host: "127.0.0.1", Port: p2}

	cc := NewClusterClientWithOptions(reg, Config{AutoReconnect: true},
		ClusterOptions{LoadBalance: LoadBalanceRoundRobin})
	defer cc.Close()
	if err := cc.Subscribe(clusterServiceKey); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	_ = reg.Register(inst1, registry.DefaultRegisterOptions())
	_ = reg.Register(inst2, registry.DefaultRegisterOptions())

	got := map[string]int{}
	for i := 0; i < 4; i++ {
		out := &pb.EchoResp{}
		err := cc.Call(clusterServiceKey, "echo", []proto.Message{&pb.EchoReq{Message: "hi"}}, out)
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		got[out.GetFrom()]++
	}
	if len(got) != 2 {
		t.Fatalf("expect round-robin to 2 instances, got %v", got)
	}
}

// 验证实例下线时连接池自动剔除。
func TestClusterClientRemovesDownInstance(t *testing.T) {
	h1 := func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
		return &pb.EchoResp{Message: "ok", From: "s1"}, nil
	}
	s1 := server.New("127.0.0.1:0")
	s1.Register(clusterServiceKey, "echo", h1)
	_ = s1.Start()
	defer s1.Stop()
	p1 := portOf(s1.Addr())

	reg := registry.NewStaticRegistry()
	defer reg.Close()
	cc := NewClusterClient(reg)
	defer cc.Close()
	_ = cc.Subscribe(clusterServiceKey)

	inst1 := registry.InstanceInfo{ServiceKey: clusterServiceKey, Host: "127.0.0.1", Port: p1}
	_ = reg.Register(inst1, registry.DefaultRegisterOptions())

	out := &pb.EchoResp{}
	if err := cc.Call(clusterServiceKey, "echo", []proto.Message{&pb.EchoReq{Message: "hi"}}, out); err != nil {
		t.Fatalf("call before down: %v", err)
	}
	if out.GetFrom() != "s1" {
		t.Fatalf("unexpected from: %s", out.GetFrom())
	}

	// 注销实例，池应变空，再调用报错
	_ = reg.Unregister(inst1)
	out2 := &pb.EchoResp{}
	err := cc.Call(clusterServiceKey, "echo", []proto.Message{&pb.EchoReq{Message: "hi"}}, out2)
	if err == nil {
		t.Fatalf("expect error after all instances down")
	}
}

func TestClusterClientReconnectsWithoutRegistryChange(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register(clusterServiceKey, "echo", func(_ []string, _ [][]byte) (proto.Message, error) {
		return &pb.EchoResp{From: "provider"}, nil
	})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	reg := registry.NewStaticRegistry()
	defer reg.Close()
	cc := NewClusterClient(reg)
	defer cc.Close()
	if err := cc.Subscribe(clusterServiceKey); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(registry.InstanceInfo{ServiceKey: clusterServiceKey, Host: "127.0.0.1",
		Port: portOf(srv.Addr())}, registry.DefaultRegisterOptions()); err != nil {
		t.Fatal(err)
	}
	call := func() error {
		var out pb.EchoResp
		err := cc.Call(clusterServiceKey, "echo", nil, &out)
		if err == nil && out.From != "provider" {
			t.Fatalf("unexpected reply: %v", &out)
		}
		return err
	}
	if err := call(); err != nil {
		t.Fatal(err)
	}
	srv.DisconnectAll()
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := call()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster connection did not recover: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func portOf(addr string) int {
	_, portStr, _ := net.SplitHostPort(addr)
	p, _ := strconv.Atoi(portStr)
	return p
}

// multicastRegistry 验证 ClusterClient 只退订自己注册的监听器。
type multicastRegistry struct {
	mu               sync.Mutex
	listeners        map[string]map[int]registry.NotifyListener
	nextID           int
	fullUnsubscribes int
}

func newMulticastRegistry() *multicastRegistry {
	return &multicastRegistry{listeners: make(map[string]map[int]registry.NotifyListener)}
}

func (m *multicastRegistry) Register(registry.InstanceInfo, registry.RegisterOptions) error {
	return nil
}

func (m *multicastRegistry) Unregister(registry.InstanceInfo) error { return nil }

func (m *multicastRegistry) Subscribe(serviceKey string, _ registry.SubscribeOptions,
	listener registry.NotifyListener) error {
	m.addListener(serviceKey, listener)
	return nil
}

func (m *multicastRegistry) SubscribeWithHandle(serviceKey string, _ registry.SubscribeOptions,
	listener registry.NotifyListener) (registry.Subscription, error) {
	id := m.addListener(serviceKey, listener)
	return subscriptionFunc(func() { m.removeListener(serviceKey, id) }), nil
}

func (m *multicastRegistry) Unsubscribe(serviceKey string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fullUnsubscribes++
	delete(m.listeners, serviceKey)
}

func (m *multicastRegistry) List(string) []registry.InstanceInfo { return nil }

func (m *multicastRegistry) Close() {}

func (m *multicastRegistry) addListener(serviceKey string, listener registry.NotifyListener) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	id := m.nextID
	if m.listeners[serviceKey] == nil {
		m.listeners[serviceKey] = make(map[int]registry.NotifyListener)
	}
	m.listeners[serviceKey][id] = listener
	return id
}

func (m *multicastRegistry) removeListener(serviceKey string, id int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	group := m.listeners[serviceKey]
	if group == nil {
		return
	}
	delete(group, id)
	if len(group) == 0 {
		delete(m.listeners, serviceKey)
	}
}

func (m *multicastRegistry) listenerCount(serviceKey string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.listeners[serviceKey])
}

type subscriptionFunc func()

func (f subscriptionFunc) Unsubscribe() { f() }

func TestClusterClientCloseKeepsSiblingSubscription(t *testing.T) {
	reg := newMulticastRegistry()
	first := NewClusterClient(reg)
	second := NewClusterClient(reg)
	if err := first.Subscribe(clusterServiceKey); err != nil {
		t.Fatalf("first subscribe: %v", err)
	}
	if err := second.Subscribe(clusterServiceKey); err != nil {
		t.Fatalf("second subscribe: %v", err)
	}
	if got := reg.listenerCount(clusterServiceKey); got != 2 {
		t.Fatalf("listeners = %d, want 2", got)
	}

	first.Close()
	if got := reg.listenerCount(clusterServiceKey); got != 1 {
		t.Fatalf("listeners after first close = %d, want 1", got)
	}
	if reg.fullUnsubscribes != 0 {
		t.Fatalf("close must not unsubscribe the whole service key, got %d", reg.fullUnsubscribes)
	}

	second.Close()
	if got := reg.listenerCount(clusterServiceKey); got != 0 {
		t.Fatalf("listeners after second close = %d, want 0", got)
	}
	if reg.fullUnsubscribes != 0 {
		t.Fatalf("precise unsubscribe expected, got %d whole-key calls", reg.fullUnsubscribes)
	}
}
