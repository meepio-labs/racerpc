//go:build nacos

package registry

import (
	"testing"
)

func TestNacosGroupAndClusterDefaults(t *testing.T) {
	config := RegistryConfig{Type: "nacos", Address: "127.0.0.1:8848"}
	if got := nacosGroup(config); got != defaultNacosGroup {
		t.Fatalf("group default = %q, want %q", got, defaultNacosGroup)
	}
	if got := nacosCluster(config); got != defaultNacosCluster {
		t.Fatalf("cluster default = %q, want %q", got, defaultNacosCluster)
	}
}

func TestNacosGroupAndClusterOverride(t *testing.T) {
	config := RegistryConfig{Extra: map[string]string{
		"group":   "racerpc-it",
		"cluster": "gray",
	}}
	if got := nacosGroup(config); got != "racerpc-it" {
		t.Fatalf("group = %q, want racerpc-it", got)
	}
	if got := nacosCluster(config); got != "gray" {
		t.Fatalf("cluster = %q, want gray", got)
	}

	config.Extra = map[string]string{"groupName": "alias", "clusterName": "alias-cluster"}
	if got := nacosGroup(config); got != "alias" {
		t.Fatalf("group alias = %q, want alias", got)
	}
	if got := nacosCluster(config); got != "alias-cluster" {
		t.Fatalf("cluster alias = %q, want alias-cluster", got)
	}
}

func TestParseNacosServers(t *testing.T) {
	servers, err := parseNacosServers("127.0.0.1:8848, https://nacos.example.com:8850")
	if err != nil {
		t.Fatalf("parse servers: %v", err)
	}
	if len(servers) != 2 {
		t.Fatalf("server count = %d, want 2", len(servers))
	}
	if servers[0].IpAddr != "127.0.0.1" || servers[0].Port != 8848 || servers[0].Scheme != "http" {
		t.Fatalf("first server = %+v", servers[0])
	}
	if servers[1].IpAddr != "nacos.example.com" || servers[1].Port != 8850 || servers[1].Scheme != "https" {
		t.Fatalf("second server = %+v", servers[1])
	}
}

func TestParseNacosServersRejectsEmptyAddress(t *testing.T) {
	if _, err := parseNacosServers(" , "); err == nil {
		t.Fatal("expected empty address error")
	}
}

func TestNacosRegistryFactoryWithoutNamingFailsCleanly(t *testing.T) {
	factory := &NacosRegistryFactory{}
	if _, err := factory.Create(RegistryConfig{Type: "nacos"}); err == nil {
		t.Fatal("expected address validation error")
	}
}

func TestNacosCloseWakesPendingSubscribers(t *testing.T) {
	sub := &nacosSubscription{group: newListenerGroup(), done: make(chan struct{})}
	registry := &NacosRegistry{
		groups:    map[string]*nacosSubscription{"svc": sub},
		subs:      map[string]func(){},
		cache:     map[string][]InstanceInfo{},
		ephemeral: map[string]bool{},
	}
	registry.Close()
	select {
	case <-sub.done:
	default:
		t.Fatal("close did not wake pending subscribers")
	}
	if sub.err != errNacosRegistryClosed {
		t.Fatalf("pending subscription error = %v, want %v", sub.err, errNacosRegistryClosed)
	}
}

func TestNacosSubscribeRejectedAfterClose(t *testing.T) {
	registry := &NacosRegistry{closed: true}
	_, err := registry.SubscribeWithHandle("svc", SubscribeOptions{}, func(string, []InstanceInfo) {})
	if err != errNacosRegistryClosed {
		t.Fatalf("subscribe after close = %v, want %v", err, errNacosRegistryClosed)
	}
}
