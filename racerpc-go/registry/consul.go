package registry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	consulDefaultTTLSeconds     = 30
	consulDefaultPollInterval   = 5 * time.Second
	consulMinPollInterval       = 200 * time.Millisecond
	consulDefaultConnectTimeout = 2 * time.Second
	consulDefaultReadTimeout    = 3 * time.Second
)

// ConsulRegistry 基于 Consul Agent HTTP API 的注册中心适配。
//
// 与 Java racerpc-registry-consul 语义对齐：临时实例附带 TTL check 并按 TTL/3 续约，
// subscribe 按 pollIntervalMs 轮询健康接口、列表变化才回调，list 失败回退最近缓存。
// 只需要标准库，没有额外依赖。
type ConsulRegistry struct {
	baseURL      string
	token        string
	username     string
	password     string
	namespace    string
	ttlSeconds   int
	pollInterval time.Duration
	client       *http.Client

	mu         sync.RWMutex
	cache      map[string][]InstanceInfo
	pollers    map[string]*consulPoller
	registered map[string]*consulRegistration
	closed     bool
}

type consulPoller struct {
	serviceKey string
	listener   NotifyListener
	stop       chan struct{}
	done       chan struct{}
}

type consulRegistration struct {
	serviceID string
	idleStop  chan struct{}
	idleDone  chan struct{}
}

type consulHealthEntry struct {
	Node struct {
		Address string `json:"Address"`
	} `json:"Node"`
	Service struct {
		Address string            `json:"Address"`
		Port    int               `json:"Port"`
		Meta    map[string]string `json:"Meta"`
		Weights struct {
			Passing int `json:"Passing"`
		} `json:"Weights"`
	} `json:"Service"`
}

// NewConsulRegistry 从 RegistryConfig 构造 Consul 适配器。
func NewConsulRegistry(config RegistryConfig) (*ConsulRegistry, error) {
	address := strings.TrimSpace(config.Address)
	if address == "" {
		return nil, fmt.Errorf("consul address required")
	}
	ttlSeconds := consulInt(config.Extra, "ttlSeconds", consulDefaultTTLSeconds)
	if ttlSeconds < 1 {
		ttlSeconds = 1
	}
	pollInterval := time.Duration(consulInt(config.Extra, "pollIntervalMs", int(consulDefaultPollInterval/time.Millisecond))) * time.Millisecond
	if pollInterval < consulMinPollInterval {
		pollInterval = consulMinPollInterval
	}
	connectTimeout := time.Duration(consulInt(config.Extra, "connectTimeoutMs",
		int(consulDefaultConnectTimeout/time.Millisecond))) * time.Millisecond
	readTimeout := time.Duration(consulInt(config.Extra, "readTimeoutMs",
		int(consulDefaultReadTimeout/time.Millisecond))) * time.Millisecond
	transport := &http.Transport{
		DialContext: (&net.Dialer{Timeout: connectTimeout}).DialContext,
	}
	return &ConsulRegistry{
		baseURL:      normalizeConsulBaseURL(address),
		token:        strings.TrimSpace(consulExtra(config.Extra, "token")),
		username:     config.Username,
		password:     config.Password,
		namespace:    strings.TrimSpace(config.Namespace),
		ttlSeconds:   ttlSeconds,
		pollInterval: pollInterval,
		client:       &http.Client{Timeout: readTimeout, Transport: transport},
		cache:        make(map[string][]InstanceInfo),
		pollers:      make(map[string]*consulPoller),
		registered:   make(map[string]*consulRegistration),
	}, nil
}

// ConsulRegistryFactory Consul 注册中心工厂。
type ConsulRegistryFactory struct{}

// Create 构造 Consul 适配器。
func (f *ConsulRegistryFactory) Create(config RegistryConfig) (Registry, error) {
	return NewConsulRegistry(config)
}

// Type 注册中心类型。
func (f *ConsulRegistryFactory) Type() string { return "consul" }

// Register 注册实例，临时实例额外创建 TTL check 并启动续约。
func (r *ConsulRegistry) Register(instance InstanceInfo, opts RegisterOptions) error {
	if err := validateConsulInstance(instance); err != nil {
		return err
	}
	serviceID := r.serviceID(instance)
	body := map[string]interface{}{
		"ID":      serviceID,
		"Name":    r.serviceName(instance.ServiceKey),
		"Address": instance.Host,
		"Port":    instance.Port,
		"Tags": []string{
			"racerpc",
			"serviceKey=" + instance.ServiceKey,
			"transportType=" + instance.TransportType,
		},
		"Meta":    consulMetadata(instance),
		"Weights": map[string]int{"Passing": consulWeight(instance.Weight)},
	}
	if opts.Ephemeral {
		body["Check"] = map[string]interface{}{
			"TTL":                            strconv.Itoa(r.ttlSeconds) + "s",
			"Status":                         "passing",
			"DeregisterCriticalServiceAfter": strconv.Itoa(consulDeregisterAfter(r.ttlSeconds)) + "s",
		}
	}
	if _, err := r.request(http.MethodPut, "/v1/agent/service/register", body); err != nil {
		return fmt.Errorf("consul register %s: %w", instance.Address(), err)
	}
	registration := &consulRegistration{
		serviceID: serviceID,
		idleStop:  make(chan struct{}),
		idleDone:  make(chan struct{}),
	}
	r.mu.Lock()
	previous := r.registered[consulInstanceKey(instance)]
	r.registered[consulInstanceKey(instance)] = registration
	r.mu.Unlock()
	if previous != nil {
		close(previous.idleStop)
	}
	if opts.Ephemeral {
		go r.keepalive(serviceID, registration)
	} else {
		close(registration.idleDone)
	}
	return nil
}

// Unregister 注销实例，并停止该实例的续约。
func (r *ConsulRegistry) Unregister(instance InstanceInfo) error {
	key := consulInstanceKey(instance)
	r.mu.Lock()
	registration := r.registered[key]
	delete(r.registered, key)
	r.mu.Unlock()
	serviceID := r.serviceID(instance)
	if registration != nil {
		serviceID = registration.serviceID
		close(registration.idleStop)
	}
	if _, err := r.request(http.MethodPut, "/v1/agent/service/deregister/"+url.PathEscape(serviceID), nil); err != nil {
		return fmt.Errorf("consul unregister %s: %w", instance.Address(), err)
	}
	return nil
}

// Subscribe 启动该服务键的轮询订阅，列表变化才回调。
func (r *ConsulRegistry) Subscribe(serviceKey string, opts SubscribeOptions, listener NotifyListener) error {
	if strings.TrimSpace(serviceKey) == "" {
		return fmt.Errorf("consul subscribe serviceKey required")
	}
	if listener == nil {
		return fmt.Errorf("consul subscribe listener required")
	}
	poller := &consulPoller{
		serviceKey: serviceKey,
		listener:   listener,
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return fmt.Errorf("consul registry closed")
	}
	previous := r.pollers[serviceKey]
	r.pollers[serviceKey] = poller
	r.mu.Unlock()
	if previous != nil {
		close(previous.stop)
	}
	go r.poll(poller)
	return nil
}

// Unsubscribe 停止服务键的轮询订阅。
func (r *ConsulRegistry) Unsubscribe(serviceKey string) {
	r.mu.Lock()
	poller := r.pollers[serviceKey]
	delete(r.pollers, serviceKey)
	r.mu.Unlock()
	if poller != nil {
		close(poller.stop)
	}
}

// List 查询当前实例，Consul 不可用时回退最近缓存。
func (r *ConsulRegistry) List(serviceKey string) []InstanceInfo {
	instances, err := r.fetch(serviceKey)
	if err == nil {
		r.mu.Lock()
		r.cache[serviceKey] = instances
		r.mu.Unlock()
		return copyInstances(instances)
	}
	r.mu.RLock()
	cached := r.cache[serviceKey]
	r.mu.RUnlock()
	if cached == nil {
		return []InstanceInfo{}
	}
	return copyInstances(cached)
}

// Close 停止轮询与续约，并尽力注销本进程登记的实例。
func (r *ConsulRegistry) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	pollers := make([]*consulPoller, 0, len(r.pollers))
	for _, poller := range r.pollers {
		pollers = append(pollers, poller)
	}
	r.pollers = make(map[string]*consulPoller)
	registrations := make(map[string]*consulRegistration, len(r.registered))
	for key, registration := range r.registered {
		registrations[key] = registration
	}
	r.registered = make(map[string]*consulRegistration)
	r.mu.Unlock()

	for _, poller := range pollers {
		close(poller.stop)
	}
	for _, registration := range registrations {
		close(registration.idleStop)
		if _, err := r.request(http.MethodPut,
			"/v1/agent/service/deregister/"+url.PathEscape(registration.serviceID), nil); err != nil {
			continue
		}
	}
}

func (r *ConsulRegistry) poll(poller *consulPoller) {
	defer close(poller.done)
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()
	var last []InstanceInfo
	notified := false
	for {
		instances, err := r.fetch(poller.serviceKey)
		if err == nil {
			r.mu.Lock()
			r.cache[poller.serviceKey] = instances
			r.mu.Unlock()
			if !notified || !sameConsulInstances(last, instances) {
				last = instances
				notified = true
				r.notify(poller, instances)
			}
		}
		select {
		case <-poller.stop:
			return
		case <-ticker.C:
		}
	}
}

func (r *ConsulRegistry) notify(poller *consulPoller, instances []InstanceInfo) {
	defer func() { _ = recover() }()
	poller.listener(poller.serviceKey, copyInstances(instances))
}

func (r *ConsulRegistry) keepalive(serviceID string, registration *consulRegistration) {
	defer close(registration.idleDone)
	interval := time.Duration(r.ttlSeconds) * time.Second / 3
	if interval < 300*time.Millisecond {
		interval = 300 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-registration.idleStop:
			return
		case <-ticker.C:
		}
		r.mu.RLock()
		closed := r.closed
		r.mu.RUnlock()
		if closed {
			return
		}
		if _, err := r.request(http.MethodPut,
			"/v1/agent/check/pass/service:"+url.PathEscape(serviceID), nil); err != nil {
			continue
		}
	}
}

func (r *ConsulRegistry) fetch(serviceKey string) ([]InstanceInfo, error) {
	path := "/v1/health/service/" + url.PathEscape(r.serviceName(serviceKey)) + "?passing=true"
	payload, err := r.request(http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	var entries []consulHealthEntry
	if err := json.Unmarshal(payload, &entries); err != nil {
		return nil, fmt.Errorf("consul decode health: %w", err)
	}
	instances := make([]InstanceInfo, 0, len(entries))
	for _, entry := range entries {
		host := strings.TrimSpace(entry.Service.Address)
		if host == "" {
			host = strings.TrimSpace(entry.Node.Address)
		}
		if host == "" || entry.Service.Port <= 0 {
			continue
		}
		meta := make(map[string]string, len(entry.Service.Meta))
		for key, value := range entry.Service.Meta {
			meta[key] = value
		}
		weight := 1.0
		if raw, ok := meta["weight"]; ok && strings.TrimSpace(raw) != "" {
			if parsed, err := strconv.ParseFloat(strings.TrimSpace(raw), 64); err == nil {
				weight = parsed
			}
		} else if entry.Service.Weights.Passing > 0 {
			weight = float64(entry.Service.Weights.Passing)
		}
		instances = append(instances, InstanceInfo{
			ServiceKey:    serviceKey,
			Host:          host,
			Port:          entry.Service.Port,
			TransportType: meta["transportType"],
			Weight:        weight,
			Metadata:      meta,
		})
	}
	return dedupeConsulInstances(instances), nil
}

func (r *ConsulRegistry) request(method, path string, body interface{}) ([]byte, error) {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = strings.NewReader(string(payload))
	}
	request, err := http.NewRequestWithContext(context.Background(), method, r.baseURL+path, reader)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if r.token != "" {
		request.Header.Set("X-Consul-Token", r.token)
	}
	if r.username != "" {
		request.SetBasicAuth(r.username, r.password)
	}
	response, err := r.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, fmt.Errorf("consul %s %s failed: %d %s",
			method, path, response.StatusCode, abbreviateConsulBody(payload))
	}
	return payload, nil
}

func (r *ConsulRegistry) serviceName(serviceKey string) string {
	hashed := serviceKey
	if r.namespace != "" {
		hashed = r.namespace + "/" + serviceKey
	}
	sum := sha256.Sum256([]byte(hashed))
	return "racerpc-" + hex.EncodeToString(sum[:])[:32]
}

func (r *ConsulRegistry) serviceID(instance InstanceInfo) string {
	host := consulSanitize(instance.Host)
	return r.serviceName(instance.ServiceKey) + "-" + host + "-" + strconv.Itoa(instance.Port)
}

func consulMetadata(instance InstanceInfo) map[string]string {
	meta := map[string]string{
		"serviceKey": instance.ServiceKey,
		"weight":     strconv.FormatFloat(instance.Weight, 'f', -1, 64),
	}
	if instance.TransportType != "" {
		meta["transportType"] = instance.TransportType
	}
	for key, value := range instance.Metadata {
		if key == "" {
			continue
		}
		if _, exists := meta[key]; exists {
			continue
		}
		meta[key] = value
	}
	return meta
}

func consulWeight(weight float64) int {
	if weight <= 0 {
		return 1
	}
	rounded := int(math.Round(weight))
	if rounded < 1 {
		return 1
	}
	return rounded
}

func consulDeregisterAfter(ttlSeconds int) int {
	value := ttlSeconds * 3
	if value < 60 {
		return 60
	}
	return value
}

func dedupeConsulInstances(instances []InstanceInfo) []InstanceInfo {
	sort.Slice(instances, func(i, j int) bool {
		return instances[i].Address() < instances[j].Address()
	})
	out := make([]InstanceInfo, 0, len(instances))
	seen := make(map[string]bool, len(instances))
	for _, instance := range instances {
		if seen[instance.Address()] {
			continue
		}
		seen[instance.Address()] = true
		out = append(out, instance)
	}
	return out
}

func sameConsulInstances(left, right []InstanceInfo) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].Address() != right[i].Address() ||
			left[i].Weight != right[i].Weight ||
			left[i].TransportType != right[i].TransportType {
			return false
		}
	}
	return true
}

func normalizeConsulBaseURL(address string) string {
	value := strings.TrimSpace(address)
	if !strings.HasPrefix(value, "http://") && !strings.HasPrefix(value, "https://") {
		value = "http://" + value
	}
	return strings.TrimRight(value, "/")
}

func consulSanitize(value string) string {
	out := make([]rune, 0, len(value))
	for _, char := range value {
		switch {
		case char >= 'a' && char <= 'z',
			char >= 'A' && char <= 'Z',
			char >= '0' && char <= '9',
			char == '_', char == '.', char == '-':
			out = append(out, char)
		default:
			out = append(out, '_')
		}
	}
	return string(out)
}

func validateConsulInstance(instance InstanceInfo) error {
	if strings.TrimSpace(instance.ServiceKey) == "" {
		return fmt.Errorf("consul instance serviceKey required")
	}
	if strings.TrimSpace(instance.Host) == "" || instance.Port <= 0 {
		return fmt.Errorf("consul instance host and port required")
	}
	return nil
}

func consulInstanceKey(instance InstanceInfo) string {
	return instance.ServiceKey + "@" + instance.Address()
}

func consulExtra(extra map[string]string, key string) string {
	if extra == nil {
		return ""
	}
	return extra[key]
}

func consulInt(extra map[string]string, key string, fallback int) int {
	raw := strings.TrimSpace(consulExtra(extra, key))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return value
}

func abbreviateConsulBody(payload []byte) string {
	value := strings.TrimSpace(string(payload))
	if len(value) <= 200 {
		return value
	}
	return value[:200] + "..."
}
