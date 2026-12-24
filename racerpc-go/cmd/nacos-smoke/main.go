//go:build nacos

// nacos-smoke 是真实 Nacos 跨语言验收使用的 Go runner。
// 配置全部从环境变量读取，避免把账号密码放进子进程命令行。
package main

import (
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/meepio-labs/racerpc/racerpc-go/registry"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "static-check":
		staticCheck()
	case "register-hold":
		registerHold(os.Args[2:])
	case "discover":
		discover(os.Args[2:])
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: nacos-smoke static-check | register-hold <serviceKey> <host> <port> <weight> | discover <serviceKey>")
	os.Exit(2)
}

func registryConfig() registry.RegistryConfig {
	return registry.RegistryConfig{
		Type:      "nacos",
		Address:   os.Getenv("RACERPC_NACOS_ADDR"),
		Namespace: os.Getenv("RACERPC_NACOS_NAMESPACE"),
		Username:  os.Getenv("RACERPC_NACOS_USERNAME"),
		Password:  os.Getenv("RACERPC_NACOS_PASSWORD"),
		Extra: map[string]string{
			"group":    envOr("RACERPC_NACOS_GROUP", "DEFAULT_GROUP"),
			"cluster":  envOr("RACERPC_NACOS_CLUSTER", "DEFAULT"),
			"logDir":   os.Getenv("RACERPC_NACOS_LOG_DIR"),
			"cacheDir": os.Getenv("RACERPC_NACOS_CACHE_DIR"),
		},
	}
}

func registerHold(args []string) {
	if len(args) != 4 {
		usage()
	}
	port, err := strconv.Atoi(args[2])
	if err != nil || port <= 0 || port > 65535 {
		fail("invalid port %q", args[2])
	}
	weight, err := strconv.ParseFloat(args[3], 64)
	if err != nil || weight <= 0 {
		fail("invalid weight %q", args[3])
	}
	instance := registry.InstanceInfo{
		ServiceKey:    args[0],
		Host:          args[1],
		Port:          port,
		Weight:        weight,
		TransportType: envOr("RACERPC_NACOS_TRANSPORT", "native"),
		Metadata: map[string]string{
			"sdk": "go",
			"run": os.Getenv("RACERPC_NACOS_RUN_ID"),
		},
	}
	reg, err := (&registry.NacosRegistryFactory{}).Create(registryConfig())
	if err != nil {
		fail("create registry: %v", err)
	}
	defer reg.Close()
	if err := reg.Register(instance, registry.DefaultRegisterOptions()); err != nil {
		fail("register: %v", err)
	}
	fmt.Printf("READY go %s\n", instance.Address())
	_, _ = io.Copy(io.Discard, os.Stdin)
	if err := reg.Unregister(instance); err != nil {
		fail("unregister: %v", err)
	}
	fmt.Printf("UNREGISTERED go %s\n", instance.Address())
}

func discover(args []string) {
	if len(args) != 1 {
		usage()
	}
	reg, err := (&registry.NacosRegistryFactory{}).Create(registryConfig())
	if err != nil {
		fail("create registry: %v", err)
	}
	defer reg.Close()
	instances := reg.List(args[0])
	if err := verifyInstances(instances); err != nil {
		fail("discover: %v", err)
	}
	fmt.Printf("DISCOVERY_OK go count=%d\n", len(instances))
}

func staticCheck() {
	reg := registry.NewStaticRegistry()
	defer reg.Close()
	first := registry.InstanceInfo{ServiceKey: "static-check", Host: "127.0.0.1", Port: 18081, Weight: 0.5}
	second := registry.InstanceInfo{ServiceKey: "static-check", Host: "127.0.0.1", Port: 18082, Weight: 1.5}
	if err := reg.Register(first, registry.DefaultRegisterOptions()); err != nil {
		fail("static register first: %v", err)
	}
	if err := reg.Register(second, registry.DefaultRegisterOptions()); err != nil {
		fail("static register second: %v", err)
	}
	assertCount(reg.List("static-check"), 2)
	if err := reg.Unregister(first); err != nil {
		fail("static unregister: %v", err)
	}
	assertCount(reg.List("static-check"), 1)
	if err := reg.Unregister(second); err != nil {
		fail("static unregister second: %v", err)
	}
	assertCount(reg.List("static-check"), 0)
	fmt.Println("STATIC_OK go")
}

func verifyInstances(instances []registry.InstanceInfo) error {
	expectedCount := -1
	if value := strings.TrimSpace(os.Getenv("RACERPC_NACOS_EXPECT_INSTANCES")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("invalid RACERPC_NACOS_EXPECT_INSTANCES %q", value)
		}
		expectedCount = parsed
	}
	if expectedCount >= 0 && len(instances) != expectedCount {
		return fmt.Errorf("instance count %d, want %d: %s", len(instances), expectedCount, summarize(instances))
	}
	expectedSDKs := csvSet(os.Getenv("RACERPC_NACOS_EXPECT_SDKS"))
	runID := os.Getenv("RACERPC_NACOS_RUN_ID")
	seen := make(map[string]bool)
	for _, instance := range instances {
		if instance.Weight <= 0 {
			return fmt.Errorf("non-positive weight for %s", instance.Address())
		}
		if instance.TransportType == "" {
			return fmt.Errorf("missing transportType for %s", instance.Address())
		}
		sdk := instance.Metadata["sdk"]
		seen[sdk] = true
		if runID != "" && instance.Metadata["run"] != runID {
			return fmt.Errorf("run id %q for %s, want %q", instance.Metadata["run"], instance.Address(), runID)
		}
	}
	for sdk := range expectedSDKs {
		if !seen[sdk] {
			return fmt.Errorf("sdk %q missing from %s", sdk, summarize(instances))
		}
	}
	return nil
}

func summarize(instances []registry.InstanceInfo) string {
	parts := make([]string, 0, len(instances))
	for _, instance := range instances {
		parts = append(parts, fmt.Sprintf("%s(sdk=%s,w=%g,t=%s)", instance.Address(),
			instance.Metadata["sdk"], instance.Weight, instance.TransportType))
	}
	sort.Strings(parts)
	return "[" + strings.Join(parts, ", ") + "]"
}

func csvSet(value string) map[string]bool {
	set := make(map[string]bool)
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			set[item] = true
		}
	}
	return set
}

func assertCount(instances []registry.InstanceInfo, want int) {
	if len(instances) != want {
		fail("static registry count %d, want %d", len(instances), want)
	}
}

func envOr(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func fail(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "NACOS_SMOKE_FAILED go: "+format+"\n", args...)
	os.Exit(1)
}
