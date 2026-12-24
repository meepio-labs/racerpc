package registry

import (
	"encoding/base64"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
)

func TestZooKeeperBasePath(t *testing.T) {
	cases := []struct {
		name   string
		config RegistryConfig
		want   string
	}{
		{name: "default", config: RegistryConfig{}, want: "/racerpc"},
		{name: "namespace", config: RegistryConfig{Namespace: "/prod/cluster"}, want: "/racerpc/prod-cluster"},
		{
			name:   "extra override wins",
			config: RegistryConfig{Namespace: "prod", Extra: map[string]string{"basePath": "custom/root/"}},
			want:   "/custom/root",
		},
	}
	for _, item := range cases {
		t.Run(item.name, func(t *testing.T) {
			if got := zookeeperBasePath(item.config); got != item.want {
				t.Fatalf("zookeeperBasePath = %q, want %q", got, item.want)
			}
		})
	}
}

func TestZooKeeperServicePathEncodesServiceKey(t *testing.T) {
	registry := &ZooKeeperRegistry{basePath: "/racerpc"}
	serviceKey := "order/OrderService:1.0.0"
	want := "/racerpc/" + base64.RawURLEncoding.EncodeToString([]byte(serviceKey))
	if got := registry.servicePath(serviceKey); got != want {
		t.Fatalf("servicePath = %q, want %q", got, want)
	}
	if strings.Contains(want, "=") {
		t.Fatalf("service path must not contain base64 padding: %q", want)
	}
}

func TestZooKeeperNodePrefixSanitizesAddress(t *testing.T) {
	instance := InstanceInfo{Host: "10.0.0.1", Port: 8080}
	if got := zookeeperNodePrefix(instance); got != "10.0.0.1_8080" {
		t.Fatalf("nodePrefix = %q, want %q", got, "10.0.0.1_8080")
	}
}

func TestZooKeeperServersSplitsConnectString(t *testing.T) {
	got := zookeeperServers(" 10.0.0.1:2181,10.0.0.2:2181 , ")
	want := []string{"10.0.0.1:2181", "10.0.0.2:2181"}
	if len(got) != len(want) {
		t.Fatalf("servers = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("servers = %v, want %v", got, want)
		}
	}
}

func TestDecodeZooKeeperInstance(t *testing.T) {
	payload := []byte(`{"host":"10.0.0.7","port":20880,"weight":2.5,"transportType":"native","metadata":{"zone":"a"}}`)
	instance, ok := decodeZooKeeperInstance("svc", payload)
	if !ok {
		t.Fatal("expected valid instance")
	}
	if instance.Address() != "10.0.0.7:20880" || instance.Weight != 2.5 ||
		instance.TransportType != "native" || instance.Metadata["zone"] != "a" {
		t.Fatalf("unexpected instance: %+v", instance)
	}

	defaultWeight, ok := decodeZooKeeperInstance("svc", []byte(`{"host":"10.0.0.8","port":20881}`))
	if !ok || defaultWeight.Weight != 1 {
		t.Fatalf("expected default weight 1, got %+v ok=%v", defaultWeight, ok)
	}
}

func TestDecodeZooKeeperInstanceRejectsInvalidPayload(t *testing.T) {
	cases := [][]byte{
		[]byte("not-json"),
		[]byte(`{"host":"","port":20880}`),
		[]byte(`{"host":"10.0.0.9","port":0}`),
	}
	for _, payload := range cases {
		if _, ok := decodeZooKeeperInstance("svc", payload); ok {
			t.Fatalf("expected invalid payload to be rejected: %s", payload)
		}
	}
}

func TestZooKeeperRegistryRejectsMissingAddress(t *testing.T) {
	if _, err := NewZooKeeperRegistry(RegistryConfig{}); err == nil {
		t.Fatal("expected error for empty address")
	}
}

func TestZooKeeperRegistryRejectsInvalidTimeout(t *testing.T) {
	_, err := NewZooKeeperRegistry(RegistryConfig{
		Address: "127.0.0.1:2181",
		Extra:   map[string]string{"sessionTimeoutMs": "not-a-number"},
	})
	if err == nil {
		t.Fatal("expected error for invalid sessionTimeoutMs")
	}
}

func TestZooKeeperRegistryFactoryType(t *testing.T) {
	factory := &ZooKeeperRegistryFactory{}
	if factory.Type() != "zookeeper" {
		t.Fatalf("factory type = %q, want zookeeper", factory.Type())
	}
}

func TestZooKeeperDedupeAndCompareInstances(t *testing.T) {
	instances := dedupeZooKeeperInstances([]InstanceInfo{
		{Host: "10.0.0.2", Port: 8080},
		{Host: "10.0.0.1", Port: 8080},
		{Host: "10.0.0.2", Port: 8080},
	})
	if len(instances) != 2 || instances[0].Address() != "10.0.0.1:8080" {
		t.Fatalf("unexpected dedupe result: %+v", instances)
	}
	if !sameZooKeeperInstances(instances, instances) {
		t.Fatal("expected identical lists to match")
	}
	if sameZooKeeperInstances(instances, instances[:1]) {
		t.Fatal("expected different lists to differ")
	}
}

// zookeeperIntegrationRegistry 连接 RACERPC_ZK_ADDR 指向的真实 ZooKeeper，
// 每个测试用独立 basePath 隔离，未设置环境变量时跳过。
func zookeeperIntegrationRegistry(t *testing.T) *ZooKeeperRegistry {
	t.Helper()
	address := strings.TrimSpace(os.Getenv("RACERPC_ZK_ADDR"))
	if address == "" {
		t.Skip("RACERPC_ZK_ADDR not set")
	}
	basePath := "/racerpc-it-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	registry, err := NewZooKeeperRegistry(RegistryConfig{
		Address: address,
		Extra:   map[string]string{"basePath": basePath, "connectionTimeoutMs": "20000"},
	})
	if err != nil {
		t.Fatalf("NewZooKeeperRegistry: %v", err)
	}
	t.Cleanup(func() {
		cleanupZooKeeperBasePath(registry)
		registry.Close()
	})
	return registry
}

func cleanupZooKeeperBasePath(registry *ZooKeeperRegistry) {
	conn, err := registry.currentConn()
	if err != nil {
		return
	}
	services, _, err := conn.Children(registry.basePath)
	if err != nil {
		return
	}
	for _, service := range services {
		servicePath := registry.basePath + "/" + service
		instances, _, err := conn.Children(servicePath)
		if err != nil {
			continue
		}
		for _, instance := range instances {
			_ = conn.Delete(servicePath+"/"+instance, -1)
		}
		_ = conn.Delete(servicePath, -1)
	}
	_ = conn.Delete(registry.basePath, -1)
}

func TestZooKeeperRegistryIntegrationRegisterAndList(t *testing.T) {
	registry := zookeeperIntegrationRegistry(t)
	serviceKey := "pay/PayService:1.0.0"
	instance := InstanceInfo{
		ServiceKey:    serviceKey,
		Host:          "10.1.2.3",
		Port:          20881,
		TransportType: "native",
		Metadata:      map[string]string{"zone": "a"},
	}
	if err := registry.Register(instance, DefaultRegisterOptions()); err != nil {
		t.Fatalf("Register: %v", err)
	}
	instances := registry.List(serviceKey)
	if len(instances) != 1 {
		t.Fatalf("List after register = %+v, want 1 instance", instances)
	}
	if instances[0].Address() != "10.1.2.3:20881" || instances[0].TransportType != "native" ||
		instances[0].Metadata["zone"] != "a" {
		t.Fatalf("unexpected instance: %+v", instances[0])
	}

	// 同一实例重复注册只保留一个节点。
	if err := registry.Register(instance, DefaultRegisterOptions()); err != nil {
		t.Fatalf("re-Register: %v", err)
	}
	if got := registry.List(serviceKey); len(got) != 1 {
		t.Fatalf("List after re-register = %+v, want 1 instance", got)
	}

	second := instance
	second.Port = 20882
	if err := registry.Register(second, DefaultRegisterOptions()); err != nil {
		t.Fatalf("Register second: %v", err)
	}
	if got := registry.List(serviceKey); len(got) != 2 || got[0].Address() != "10.1.2.3:20881" ||
		got[1].Address() != "10.1.2.3:20882" {
		t.Fatalf("List with two instances = %+v", got)
	}

	if err := registry.Unregister(instance); err != nil {
		t.Fatalf("Unregister: %v", err)
	}
	if got := registry.List(serviceKey); len(got) != 1 || got[0].Port != 20882 {
		t.Fatalf("List after unregister = %+v", got)
	}
	if err := registry.Unregister(second); err != nil {
		t.Fatalf("Unregister second: %v", err)
	}
	if got := registry.List(serviceKey); len(got) != 0 {
		t.Fatalf("List after unregister all = %+v, want empty", got)
	}
}

func TestZooKeeperRegistryIntegrationSubscribe(t *testing.T) {
	registry := zookeeperIntegrationRegistry(t)
	serviceKey := "order/OrderService:1.0.0"
	updates := make(chan []InstanceInfo, 16)
	if err := registry.Subscribe(serviceKey, SubscribeOptions{}, func(key string, instances []InstanceInfo) {
		if key != serviceKey {
			t.Errorf("listener key = %q, want %q", key, serviceKey)
		}
		updates <- instances
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	waitZooKeeperUpdate(t, updates, 0)

	instance := InstanceInfo{ServiceKey: serviceKey, Host: "10.9.9.9", Port: 20880, TransportType: "native"}
	if err := registry.Register(instance, DefaultRegisterOptions()); err != nil {
		t.Fatalf("Register: %v", err)
	}
	added := waitZooKeeperUpdate(t, updates, 1)
	if added[0].Address() != "10.9.9.9:20880" {
		t.Fatalf("unexpected added instance: %+v", added[0])
	}

	if err := registry.Unregister(instance); err != nil {
		t.Fatalf("Unregister: %v", err)
	}
	waitZooKeeperUpdate(t, updates, 0)
}

// 直接按 Java 适配的路径与节点数据格式写入，验证 Go 端读取同一份注册数据。
func TestZooKeeperRegistryIntegrationReadsJavaLayout(t *testing.T) {
	registry := zookeeperIntegrationRegistry(t)
	serviceKey := "java/com.example.JavaService:2.0.0"
	conn, err := registry.currentConn()
	if err != nil {
		t.Fatalf("currentConn: %v", err)
	}
	servicePath := registry.servicePath(serviceKey)
	if err := zookeeperEnsurePath(conn, servicePath); err != nil {
		t.Fatalf("ensure path: %v", err)
	}
	payload := []byte(`{"host":"10.20.30.40","port":18080,"weight":1.0,"transportType":"native","metadata":{"zone":"java"}}`)
	path, err := conn.Create(servicePath+"/10.20.30.40_18080-", payload,
		zk.FlagEphemeral|zk.FlagSequence, zk.WorldACL(zk.PermAll))
	if err != nil {
		t.Fatalf("create java style node: %v", err)
	}
	defer func() { _ = conn.Delete(path, -1) }()

	instances := registry.List(serviceKey)
	if len(instances) != 1 {
		t.Fatalf("List = %+v, want 1 instance", instances)
	}
	got := instances[0]
	if got.Address() != "10.20.30.40:18080" || got.TransportType != "native" || got.Metadata["zone"] != "java" {
		t.Fatalf("unexpected instance: %+v", got)
	}
}

func waitZooKeeperUpdate(t *testing.T, updates <-chan []InstanceInfo, want int) []InstanceInfo {
	t.Helper()
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case got := <-updates:
			if len(got) == want {
				return got
			}
		case <-timeout.C:
			t.Fatalf("timed out waiting for %d instances", want)
		}
	}
}
