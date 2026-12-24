package registry

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const consulTestServiceKey = "default/com.example.OrderService:1.0.0"

type fakeConsul struct {
	mu       sync.Mutex
	services map[string]map[string]interface{}
	passes   int64
	token    string
	auth     string
	server   *httptest.Server
}

func newFakeConsul(t *testing.T) *fakeConsul {
	t.Helper()
	fake := &fakeConsul{services: make(map[string]map[string]interface{})}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.handle))
	t.Cleanup(fake.server.Close)
	return fake
}

func (f *fakeConsul) addr() string {
	return strings.TrimPrefix(f.server.URL, "http://")
}

func (f *fakeConsul) handle(writer http.ResponseWriter, request *http.Request) {
	f.mu.Lock()
	f.token = request.Header.Get("X-Consul-Token")
	f.auth = request.Header.Get("Authorization")
	f.mu.Unlock()
	path := request.URL.Path
	writer.Header().Set("Content-Type", "application/json")
	switch {
	case path == "/v1/agent/service/register" && request.Method == http.MethodPut:
		body, err := io.ReadAll(request.Body)
		if err != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		var entry map[string]interface{}
		if err := json.Unmarshal(body, &entry); err != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		id, _ := entry["ID"].(string)
		f.mu.Lock()
		f.services[id] = entry
		f.mu.Unlock()
		writer.WriteHeader(http.StatusOK)
	case strings.HasPrefix(path, "/v1/agent/service/deregister/"):
		id := strings.TrimPrefix(path, "/v1/agent/service/deregister/")
		f.mu.Lock()
		delete(f.services, id)
		f.mu.Unlock()
		writer.WriteHeader(http.StatusOK)
	case strings.HasPrefix(path, "/v1/agent/check/pass/"):
		atomic.AddInt64(&f.passes, 1)
		writer.WriteHeader(http.StatusOK)
	case strings.HasPrefix(path, "/v1/health/service/"):
		name := strings.TrimPrefix(path, "/v1/health/service/")
		_ = json.NewEncoder(writer).Encode(f.health(name))
	default:
		writer.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeConsul) health(name string) []map[string]interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	entries := make([]map[string]interface{}, 0, len(f.services))
	for _, service := range f.services {
		if service["Name"] != name {
			continue
		}
		entries = append(entries, map[string]interface{}{
			"Node": map[string]interface{}{"Address": service["Address"]},
			"Service": map[string]interface{}{
				"Address": service["Address"],
				"Port":    service["Port"],
				"Meta":    service["Meta"],
				"Weights": service["Weights"],
			},
		})
	}
	return entries
}

func (f *fakeConsul) registeredCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.services)
}

func newTestConsulRegistry(t *testing.T, fake *fakeConsul) *ConsulRegistry {
	t.Helper()
	reg, err := NewConsulRegistry(RegistryConfig{
		Type:     "consul",
		Address:  fake.addr(),
		Username: "user",
		Password: "pass",
		Extra: map[string]string{
			"ttlSeconds":     "1",
			"pollIntervalMs": "200",
			"token":          "secret-token",
		},
	})
	if err != nil {
		t.Fatalf("NewConsulRegistry: %v", err)
	}
	t.Cleanup(reg.Close)
	return reg
}

func consulTestInstance(port int, weight float64) InstanceInfo {
	return InstanceInfo{
		ServiceKey:    consulTestServiceKey,
		Host:          "127.0.0.1",
		Port:          port,
		TransportType: "native",
		Weight:        weight,
		Metadata:      map[string]string{"zone": "zone-" + itoa(port)},
	}
}

func TestConsulRegistryRegisterListAndSubscribe(t *testing.T) {
	fake := newFakeConsul(t)
	registry := newTestConsulRegistry(t, fake)
	if err := registry.Register(consulTestInstance(19001, 1), DefaultRegisterOptions()); err != nil {
		t.Fatalf("register first: %v", err)
	}
	if err := registry.Register(consulTestInstance(19002, 3), DefaultRegisterOptions()); err != nil {
		t.Fatalf("register second: %v", err)
	}

	listed := registry.List(consulTestServiceKey)
	if len(listed) != 2 {
		t.Fatalf("list size = %d, want 2", len(listed))
	}
	if listed[0].Address() != "127.0.0.1:19001" || listed[1].Address() != "127.0.0.1:19002" {
		t.Fatalf("list order = %s,%s", listed[0].Address(), listed[1].Address())
	}
	if listed[1].Weight != 3 {
		t.Fatalf("weight = %v, want 3", listed[1].Weight)
	}
	if listed[1].TransportType != "native" || listed[1].Metadata["zone"] != "zone-19002" {
		t.Fatalf("transport/metadata lost: %+v", listed[1])
	}
	if fake.token != "secret-token" || fake.auth == "" {
		t.Fatalf("token=%q auth=%q", fake.token, fake.auth)
	}

	events := make(chan []InstanceInfo, 16)
	if err := registry.Subscribe(consulTestServiceKey, SubscribeOptions{},
		func(_ string, instances []InstanceInfo) { events <- instances }); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if got, ok := awaitConsulEvent(events, 2, 5*time.Second); !ok || len(got) != 2 {
		t.Fatalf("initial event = %d, want 2", len(got))
	}
	if err := registry.Register(consulTestInstance(19003, 1), DefaultRegisterOptions()); err != nil {
		t.Fatalf("register third: %v", err)
	}
	if got, ok := awaitConsulEvent(events, 3, 5*time.Second); !ok || len(got) != 3 {
		t.Fatalf("event after register = %d, want 3", len(got))
	}
	if err := registry.Unregister(consulTestInstance(19003, 1)); err != nil {
		t.Fatalf("unregister third: %v", err)
	}
	if got, ok := awaitConsulEvent(events, 2, 5*time.Second); !ok || len(got) != 2 {
		t.Fatalf("event after unregister = %d, want 2", len(got))
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && atomic.LoadInt64(&fake.passes) == 0 {
		time.Sleep(50 * time.Millisecond)
	}
	if atomic.LoadInt64(&fake.passes) == 0 {
		t.Fatal("TTL keepalive should reach Consul")
	}

	registry.Unsubscribe(consulTestServiceKey)
	registry.Close()
	if got := fake.registeredCount(); got != 0 {
		t.Fatalf("close should deregister everything, left %d", got)
	}
}

func TestConsulRegistryMulticastSubscription(t *testing.T) {
	fake := newFakeConsul(t)
	registry := newTestConsulRegistry(t, fake)
	if err := registry.Register(consulTestInstance(19021, 1), DefaultRegisterOptions()); err != nil {
		t.Fatalf("register: %v", err)
	}

	firstEvents := make(chan []InstanceInfo, 16)
	secondEvents := make(chan []InstanceInfo, 16)
	first, err := registry.SubscribeWithHandle(consulTestServiceKey, SubscribeOptions{},
		func(_ string, instances []InstanceInfo) { firstEvents <- instances })
	if err != nil {
		t.Fatalf("first subscribe: %v", err)
	}
	second, err := registry.SubscribeWithHandle(consulTestServiceKey, SubscribeOptions{},
		func(_ string, instances []InstanceInfo) { secondEvents <- instances })
	if err != nil {
		t.Fatalf("second subscribe: %v", err)
	}

	if got, ok := awaitConsulEvent(firstEvents, 1, 5*time.Second); !ok {
		t.Fatalf("first listener initial event = %d, want 1", len(got))
	}
	if got, ok := awaitConsulEvent(secondEvents, 1, 5*time.Second); !ok {
		t.Fatalf("second listener initial event = %d, want 1", len(got))
	}

	// 退订第一个监听器后，第二个仍应收到变化，轮询器不能被停掉。
	first.Unsubscribe()
	if err := registry.Register(consulTestInstance(19022, 1), DefaultRegisterOptions()); err != nil {
		t.Fatalf("register second: %v", err)
	}
	if got, ok := awaitConsulEvent(secondEvents, 2, 5*time.Second); !ok {
		t.Fatalf("second listener event = %d, want 2", len(got))
	}
	select {
	case got := <-firstEvents:
		t.Fatalf("unsubscribed listener still notified with %d instances", len(got))
	case <-time.After(300 * time.Millisecond):
	}

	second.Unsubscribe()
	registry.mu.RLock()
	pollers := len(registry.pollers)
	registry.mu.RUnlock()
	if pollers != 0 {
		t.Fatalf("poller kept after last listener removed: %d", pollers)
	}
	registry.Close()
}

func TestConsulRegistryListFallsBackToCache(t *testing.T) {
	fake := newFakeConsul(t)
	registry := newTestConsulRegistry(t, fake)
	if err := registry.Register(consulTestInstance(19011, 1), DefaultRegisterOptions()); err != nil {
		t.Fatalf("register: %v", err)
	}
	if got := registry.List(consulTestServiceKey); len(got) != 1 {
		t.Fatalf("list size = %d, want 1", len(got))
	}

	fake.server.Close()

	cached := registry.List(consulTestServiceKey)
	if len(cached) != 1 || cached[0].Address() != "127.0.0.1:19011" {
		t.Fatalf("cached list = %+v", cached)
	}
}

func TestConsulRegistryFactoryType(t *testing.T) {
	factory := &ConsulRegistryFactory{}
	if factory.Type() != "consul" {
		t.Fatalf("type = %q", factory.Type())
	}
	created, err := factory.Create(RegistryConfig{Address: "127.0.0.1:8500"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	created.Close()
}

func awaitConsulEvent(events chan []InstanceInfo, expected int, timeout time.Duration) ([]InstanceInfo, bool) {
	deadline := time.After(timeout)
	for {
		select {
		case event := <-events:
			if len(event) == expected {
				return event, true
			}
		case <-deadline:
			return nil, false
		}
	}
}
