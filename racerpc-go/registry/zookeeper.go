package registry

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
)

const (
	zookeeperDefaultBasePath       = "/racerpc"
	zookeeperDefaultSessionTimeout = 30 * time.Second
	zookeeperDefaultConnectTimeout = 15 * time.Second
	zookeeperConnectPollInterval   = 50 * time.Millisecond
)

// ZooKeeperRegistry 基于 ZooKeeper 原生客户端的注册中心适配，与 Java
// racerpc-registry-zookeeper 语义对齐。
//
// 路径布局：<basePath>/<base64url(serviceKey)>/<host>_<port>-0000000000。
// Provider 节点使用 EPHEMERAL|SEQUENCE，会话断开后由 ZooKeeper 自动清理；
// 会话过期后客户端会重建会话并重新注册实例、重挂所有子节点 watch；
// 订阅使用一次性子节点 watch，每次事件后重新挂载，一直保留本地缓存兜底。
//
// 配置项（extra）：
//   - basePath：根路径，默认 /racerpc；配置 namespace 时追加为 /racerpc/<namespace>
//   - sessionTimeoutMs：会话超时，默认 30000
//   - connectionTimeoutMs：建连超时，默认 15000
type ZooKeeperRegistry struct {
	address           string
	basePath          string
	sessionTimeout    time.Duration
	connectionTimeout time.Duration

	mu              sync.RWMutex
	conn            *zk.Conn
	closed          bool
	sessionLost     bool
	cache           map[string][]InstanceInfo
	watches         map[string]*zookeeperWatch
	registered      map[string]InstanceInfo
	registeredPaths map[string]string
	needsReregister map[string]struct{}

	// registrationMu 串行化注册/注销，避免同实例并发创建出多个临时节点。
	registrationMu sync.Mutex
	// maintenanceMu 保证会话恢复后的重注册与重挂 watch 串行执行。
	maintenanceMu sync.Mutex
	// subMu 串行化订阅与退订，避免同一服务键并发创建出多个 watch。
	subMu sync.Mutex
}

// zookeeperInstanceData Provider 节点数据，字段名与 Java InstanceData 保持一致。
type zookeeperInstanceData struct {
	Host          string            `json:"host"`
	Port          int               `json:"port"`
	Weight        float64           `json:"weight"`
	TransportType string            `json:"transportType"`
	Metadata      map[string]string `json:"metadata"`
}

// NewZooKeeperRegistry 从 RegistryConfig 构造 ZooKeeper 适配器，并等待会话建立。
func NewZooKeeperRegistry(config RegistryConfig) (*ZooKeeperRegistry, error) {
	address := strings.TrimSpace(config.Address)
	if address == "" {
		return nil, fmt.Errorf("rpc.registry.address is required for ZooKeeper")
	}
	sessionTimeout, err := zookeeperExtraMillis(config.Extra, "sessionTimeoutMs", zookeeperDefaultSessionTimeout)
	if err != nil {
		return nil, err
	}
	connectionTimeout, err := zookeeperExtraMillis(config.Extra, "connectionTimeoutMs", zookeeperDefaultConnectTimeout)
	if err != nil {
		return nil, err
	}
	registry := &ZooKeeperRegistry{
		address:           address,
		basePath:          zookeeperBasePath(config),
		sessionTimeout:    sessionTimeout,
		connectionTimeout: connectionTimeout,
		cache:             make(map[string][]InstanceInfo),
		watches:           make(map[string]*zookeeperWatch),
		registered:        make(map[string]InstanceInfo),
		registeredPaths:   make(map[string]string),
		needsReregister:   make(map[string]struct{}),
	}
	conn, events, err := zk.Connect(zookeeperServers(address), sessionTimeout, zk.WithLogInfo(false))
	if err != nil {
		return nil, fmt.Errorf("connect ZooKeeper %s: %w", address, err)
	}
	registry.conn = conn
	go registry.watchSession(events)
	if err := registry.waitForSession(); err != nil {
		registry.Close()
		return nil, err
	}
	return registry, nil
}

// ZooKeeperRegistryFactory ZooKeeper 注册中心工厂。
type ZooKeeperRegistryFactory struct{}

// Create 构造 ZooKeeper 适配器。
func (f *ZooKeeperRegistryFactory) Create(config RegistryConfig) (Registry, error) {
	return NewZooKeeperRegistry(config)
}

// Type 注册中心类型。
func (f *ZooKeeperRegistryFactory) Type() string { return "zookeeper" }

// Register 注册临时实例。同一实例重复注册会先删除上一轮节点。
func (r *ZooKeeperRegistry) Register(instance InstanceInfo, opts RegisterOptions) error {
	if err := validateZooKeeperInstance(instance); err != nil {
		return err
	}
	key := zookeeperInstanceKey(instance)
	r.registrationMu.Lock()
	defer r.registrationMu.Unlock()

	r.mu.RLock()
	previous := r.registeredPaths[key]
	r.mu.RUnlock()
	r.deleteQuietly(previous)

	path, err := r.createEphemeral(instance)
	if err != nil {
		return fmt.Errorf("zookeeper register %s@%s: %w", instance.ServiceKey, instance.Address(), err)
	}
	r.mu.Lock()
	r.registered[key] = instance
	r.registeredPaths[key] = path
	delete(r.needsReregister, key)
	r.mu.Unlock()
	return nil
}

// Unregister 注销实例，优先删除本进程登记的节点，其次按 host+port 扫描删除。
func (r *ZooKeeperRegistry) Unregister(instance InstanceInfo) error {
	key := zookeeperInstanceKey(instance)
	r.registrationMu.Lock()
	defer r.registrationMu.Unlock()

	r.mu.Lock()
	delete(r.registered, key)
	delete(r.needsReregister, key)
	tracked := r.registeredPaths[key]
	delete(r.registeredPaths, key)
	r.mu.Unlock()

	if tracked != "" {
		r.deleteQuietly(tracked)
		return nil
	}
	if err := r.deleteMatchingNodes(instance); err != nil {
		return fmt.Errorf("zookeeper unregister %s@%s: %w", instance.ServiceKey, instance.Address(), err)
	}
	return nil
}

// Subscribe 挂载子节点 watch，首次立即回调一次当前实例列表。
func (r *ZooKeeperRegistry) Subscribe(serviceKey string, opts SubscribeOptions, listener NotifyListener) error {
	_, err := r.SubscribeWithHandle(serviceKey, opts, listener)
	return err
}

// SubscribeWithHandle 挂载监听器并返回精确退订句柄。同一服务键只保留一个
// 子节点 watch，事件扇出给全部本地监听器。
func (r *ZooKeeperRegistry) SubscribeWithHandle(serviceKey string, opts SubscribeOptions, listener NotifyListener) (Subscription, error) {
	if strings.TrimSpace(serviceKey) == "" {
		return nil, fmt.Errorf("zookeeper subscribe serviceKey required")
	}
	if listener == nil {
		return nil, fmt.Errorf("zookeeper subscribe listener required")
	}
	r.subMu.Lock()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		r.subMu.Unlock()
		return nil, fmt.Errorf("zookeeper registry closed")
	}
	watch := r.watches[serviceKey]
	first := watch == nil
	if first {
		watch = newZookeeperWatch(r, serviceKey)
		r.watches[serviceKey] = watch
	}
	id, snapshot, hasSnapshot := watch.group.add(listener)
	r.mu.Unlock()
	if !first {
		r.subMu.Unlock()
		if hasSnapshot {
			notifyListener(listener, serviceKey, snapshot)
		}
		return newSubscription(func() { r.unsubscribeOne(serviceKey, id) }), nil
	}

	conn, err := r.currentConn()
	if err == nil {
		err = zookeeperEnsurePath(conn, r.servicePath(serviceKey))
	}
	if err != nil {
		r.dropWatchListener(serviceKey, watch, id)
		r.subMu.Unlock()
		return nil, fmt.Errorf("zookeeper subscribe %s: %w", serviceKey, err)
	}
	r.subMu.Unlock()
	watch.refresh()
	if hasSnapshot {
		notifyListener(listener, serviceKey, snapshot)
	}
	return newSubscription(func() { r.unsubscribeOne(serviceKey, id) }), nil
}

// Unsubscribe 停止服务键的订阅。
func (r *ZooKeeperRegistry) Unsubscribe(serviceKey string) {
	r.subMu.Lock()
	defer r.subMu.Unlock()
	r.mu.Lock()
	watch := r.watches[serviceKey]
	delete(r.watches, serviceKey)
	r.mu.Unlock()
	if watch != nil {
		watch.close()
	}
}

// unsubscribeOne 只移除一个监听器；最后一个监听器移除后才停止 watch。
func (r *ZooKeeperRegistry) unsubscribeOne(serviceKey string, id uint64) {
	r.subMu.Lock()
	defer r.subMu.Unlock()
	r.mu.Lock()
	watch := r.watches[serviceKey]
	if watch == nil {
		r.mu.Unlock()
		return
	}
	if watch.group.remove(id) > 0 {
		r.mu.Unlock()
		return
	}
	delete(r.watches, serviceKey)
	r.mu.Unlock()
	watch.close()
}

func (r *ZooKeeperRegistry) dropWatchListener(serviceKey string, watch *zookeeperWatch, id uint64) {
	r.mu.Lock()
	remaining := watch.group.remove(id)
	if r.watches[serviceKey] == watch && remaining == 0 {
		delete(r.watches, serviceKey)
	}
	r.mu.Unlock()
	if remaining == 0 {
		watch.close()
	}
}

// List 查询当前实例，ZooKeeper 不可用时回退最近缓存。
func (r *ZooKeeperRegistry) List(serviceKey string) []InstanceInfo {
	conn, err := r.currentConn()
	if err != nil {
		return r.cachedInstances(serviceKey)
	}
	children, _, err := conn.Children(r.servicePath(serviceKey))
	if err != nil {
		if err == zk.ErrNoNode {
			r.storeCache(serviceKey, []InstanceInfo{})
			return []InstanceInfo{}
		}
		return r.cachedInstances(serviceKey)
	}
	instances := r.readInstances(conn, serviceKey, children)
	r.storeCache(serviceKey, instances)
	return instances
}

// Close 停止所有 watch 并关闭会话。临时节点由 ZooKeeper 在会话关闭后清理。
func (r *ZooKeeperRegistry) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	watches := make([]*zookeeperWatch, 0, len(r.watches))
	for _, watch := range r.watches {
		watches = append(watches, watch)
	}
	r.watches = make(map[string]*zookeeperWatch)
	conn := r.conn
	r.mu.Unlock()

	for _, watch := range watches {
		watch.close()
	}
	if conn != nil {
		conn.Close()
	}
}

func (r *ZooKeeperRegistry) waitForSession() error {
	deadline := time.Now().Add(r.connectionTimeout)
	for {
		if _, err := r.currentConn(); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("connect ZooKeeper timed out: %s", r.address)
		}
		time.Sleep(zookeeperConnectPollInterval)
	}
}

func (r *ZooKeeperRegistry) watchSession(events <-chan zk.Event) {
	for event := range events {
		switch event.State {
		case zk.StateExpired:
			r.onSessionExpired()
		case zk.StateHasSession:
			r.onSessionReady()
		}
	}
}

func (r *ZooKeeperRegistry) onSessionExpired() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	// 会话过期后临时节点与 watch 都已被服务端清理，本地记录的节点路径全部失效。
	r.sessionLost = true
	r.registeredPaths = make(map[string]string)
	for key := range r.registered {
		r.needsReregister[key] = struct{}{}
	}
	r.mu.Unlock()
}

func (r *ZooKeeperRegistry) onSessionReady() {
	r.mu.Lock()
	reconnect := r.sessionLost
	r.sessionLost = false
	r.mu.Unlock()
	if !reconnect || r.isClosed() {
		return
	}
	go func() {
		r.maintenanceMu.Lock()
		defer r.maintenanceMu.Unlock()
		r.reregisterAll()
		r.refreshWatches()
	}()
}

func (r *ZooKeeperRegistry) reregisterAll() {
	r.mu.RLock()
	pending := make(map[string]InstanceInfo, len(r.needsReregister))
	for key := range r.needsReregister {
		if instance, ok := r.registered[key]; ok {
			pending[key] = instance
		}
	}
	r.mu.RUnlock()

	for key, instance := range pending {
		if r.isClosed() {
			return
		}
		r.registrationMu.Lock()
		path, err := r.createEphemeral(instance)
		if err == nil {
			r.mu.Lock()
			r.registeredPaths[key] = path
			delete(r.needsReregister, key)
			r.mu.Unlock()
		}
		r.registrationMu.Unlock()
	}

	// 实例在此期间已被注销的 key 直接丢弃，避免重连后重复注册。
	r.mu.Lock()
	for key := range r.needsReregister {
		if _, ok := r.registered[key]; !ok {
			delete(r.needsReregister, key)
		}
	}
	r.mu.Unlock()
}

func (r *ZooKeeperRegistry) refreshWatches() {
	r.mu.RLock()
	watches := make([]*zookeeperWatch, 0, len(r.watches))
	for _, watch := range r.watches {
		watches = append(watches, watch)
	}
	r.mu.RUnlock()
	for _, watch := range watches {
		watch.refresh()
	}
}

func (r *ZooKeeperRegistry) createEphemeral(instance InstanceInfo) (string, error) {
	conn, err := r.currentConn()
	if err != nil {
		return "", err
	}
	servicePath := r.servicePath(instance.ServiceKey)
	if err := zookeeperEnsurePath(conn, servicePath); err != nil {
		return "", err
	}
	payload, err := json.Marshal(zookeeperInstanceData{
		Host:          instance.Host,
		Port:          instance.Port,
		Weight:        zookeeperWeight(instance.Weight),
		TransportType: instance.TransportType,
		Metadata:      instance.Metadata,
	})
	if err != nil {
		return "", err
	}
	prefix := servicePath + "/" + zookeeperNodePrefix(instance) + "-"
	return conn.Create(prefix, payload, zk.FlagEphemeral|zk.FlagSequence, zk.WorldACL(zk.PermAll))
}

func (r *ZooKeeperRegistry) deleteMatchingNodes(instance InstanceInfo) error {
	conn, err := r.currentConn()
	if err != nil {
		return err
	}
	path := r.servicePath(instance.ServiceKey)
	children, _, err := conn.Children(path)
	if err != nil {
		if err == zk.ErrNoNode {
			return nil
		}
		return err
	}
	for _, child := range children {
		childPath := path + "/" + child
		found, ok := r.readInstance(conn, instance.ServiceKey, childPath)
		if !ok {
			continue
		}
		if found.Host == instance.Host && found.Port == instance.Port {
			r.deleteQuietly(childPath)
		}
	}
	return nil
}

func (r *ZooKeeperRegistry) deleteQuietly(path string) {
	if path == "" {
		return
	}
	conn, err := r.currentConn()
	if err != nil {
		return
	}
	_ = conn.Delete(path, -1)
}

func (r *ZooKeeperRegistry) readInstances(conn *zk.Conn, serviceKey string, children []string) []InstanceInfo {
	path := r.servicePath(serviceKey)
	instances := make([]InstanceInfo, 0, len(children))
	for _, child := range children {
		instance, ok := r.readInstance(conn, serviceKey, path+"/"+child)
		if ok {
			instances = append(instances, instance)
		}
	}
	return dedupeZooKeeperInstances(instances)
}

func (r *ZooKeeperRegistry) readInstance(conn *zk.Conn, serviceKey, path string) (InstanceInfo, bool) {
	payload, _, err := conn.Get(path)
	if err != nil {
		return InstanceInfo{}, false
	}
	return decodeZooKeeperInstance(serviceKey, payload)
}

// decodeZooKeeperInstance 解析节点数据，非法数据直接跳过，不阻断整次查询。
func decodeZooKeeperInstance(serviceKey string, payload []byte) (InstanceInfo, bool) {
	var data zookeeperInstanceData
	if err := json.Unmarshal(payload, &data); err != nil {
		return InstanceInfo{}, false
	}
	if strings.TrimSpace(data.Host) == "" || data.Port <= 0 {
		return InstanceInfo{}, false
	}
	return InstanceInfo{
		ServiceKey:    serviceKey,
		Host:          data.Host,
		Port:          data.Port,
		Weight:        zookeeperWeight(data.Weight),
		TransportType: data.TransportType,
		Metadata:      data.Metadata,
	}, true
}

func (r *ZooKeeperRegistry) currentConn() (*zk.Conn, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, fmt.Errorf("zookeeper registry closed")
	}
	if r.conn == nil || r.conn.State() != zk.StateHasSession {
		return nil, fmt.Errorf("zookeeper session not established: %s", r.address)
	}
	return r.conn, nil
}

func (r *ZooKeeperRegistry) isClosed() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.closed
}

func (r *ZooKeeperRegistry) storeCache(serviceKey string, instances []InstanceInfo) {
	r.mu.Lock()
	r.cache[serviceKey] = instances
	r.mu.Unlock()
}

func (r *ZooKeeperRegistry) lookupCache(serviceKey string) ([]InstanceInfo, bool) {
	r.mu.RLock()
	cached, ok := r.cache[serviceKey]
	r.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return copyInstances(cached), true
}

func (r *ZooKeeperRegistry) cachedInstances(serviceKey string) []InstanceInfo {
	cached, ok := r.lookupCache(serviceKey)
	if !ok {
		return []InstanceInfo{}
	}
	return cached
}

func (r *ZooKeeperRegistry) servicePath(serviceKey string) string {
	encoded := base64.RawURLEncoding.EncodeToString([]byte(serviceKey))
	return r.basePath + "/" + encoded
}

// zookeeperWatch 单个服务键的子节点 watch，事件后重新挂载一次。
type zookeeperWatch struct {
	registry   *ZooKeeperRegistry
	serviceKey string
	group      *listenerGroup

	mu     sync.Mutex
	closed bool
}

func newZookeeperWatch(registry *ZooKeeperRegistry, serviceKey string) *zookeeperWatch {
	return &zookeeperWatch{registry: registry, serviceKey: serviceKey, group: newListenerGroup()}
}

func (w *zookeeperWatch) close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
}

func (w *zookeeperWatch) refresh() {
	conn, err := w.registry.currentConn()
	if err != nil {
		w.fallbackToCache()
		return
	}
	path := w.registry.servicePath(w.serviceKey)
	children, _, events, err := conn.ChildrenW(path)
	if err == zk.ErrNoNode {
		// 服务路径被清空后重新创建，再挂一次 watch。
		if ensureErr := zookeeperEnsurePath(conn, path); ensureErr == nil {
			children, _, events, err = conn.ChildrenW(path)
		}
	}
	if err != nil {
		w.fallbackToCache()
		return
	}

	instances := w.registry.readInstances(conn, w.serviceKey, children)
	w.registry.storeCache(w.serviceKey, instances)

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()

	// 一次性 watch：拿到事件后回到 refresh 重新挂载。
	go w.waitForEvent(events)
	w.group.publish(w.serviceKey, instances)
}

func (w *zookeeperWatch) waitForEvent(events <-chan zk.Event) {
	event, ok := <-events
	if !ok {
		return
	}
	if event.Type == zk.EventNotWatching {
		return
	}
	w.refresh()
}

func (w *zookeeperWatch) fallbackToCache() {
	cached, ok := w.registry.lookupCache(w.serviceKey)
	if !ok {
		return
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()
	w.group.publish(w.serviceKey, cached)
}

func zookeeperEnsurePath(conn *zk.Conn, path string) error {
	current := ""
	for _, segment := range strings.Split(strings.Trim(path, "/"), "/") {
		if segment == "" {
			continue
		}
		current += "/" + segment
		if _, err := conn.Create(current, []byte{}, 0, zk.WorldACL(zk.PermAll)); err != nil && err != zk.ErrNodeExists {
			return err
		}
	}
	return nil
}

func zookeeperBasePath(config RegistryConfig) string {
	if configured := strings.TrimSpace(config.Extra["basePath"]); configured != "" {
		return zookeeperNormalizePath(configured)
	}
	namespace := strings.Trim(strings.TrimSpace(config.Namespace), "/")
	if namespace == "" {
		return zookeeperDefaultBasePath
	}
	return zookeeperNormalizePath(zookeeperDefaultBasePath + "/" + strings.ReplaceAll(namespace, "/", "-"))
}

// zookeeperServers 解析连接串，支持 host1:2181,host2:2181 多地址。
func zookeeperServers(address string) []string {
	servers := make([]string, 0, 2)
	for _, part := range strings.Split(address, ",") {
		if server := strings.TrimSpace(part); server != "" {
			servers = append(servers, server)
		}
	}
	return servers
}

func zookeeperNormalizePath(value string) string {
	path := strings.TrimSpace(value)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	for len(path) > 1 && strings.HasSuffix(path, "/") {
		path = strings.TrimSuffix(path, "/")
	}
	return path
}

func zookeeperExtraMillis(extra map[string]string, key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(extra[key])
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("invalid %s: %s", key, raw)
	}
	return time.Duration(parsed) * time.Millisecond, nil
}

func zookeeperNodePrefix(instance InstanceInfo) string {
	address := strings.NewReplacer(":", "_", "/", "_").Replace(instance.Address())
	out := make([]rune, 0, len(address))
	for _, char := range address {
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

func zookeeperWeight(weight float64) float64 {
	if weight <= 0 {
		return 1
	}
	return weight
}

func zookeeperInstanceKey(instance InstanceInfo) string {
	return instance.ServiceKey + "@" + instance.Address()
}

func validateZooKeeperInstance(instance InstanceInfo) error {
	if strings.TrimSpace(instance.ServiceKey) == "" || strings.TrimSpace(instance.Host) == "" || instance.Port <= 0 {
		return fmt.Errorf("zookeeper instance requires serviceKey, host and port")
	}
	return nil
}

func dedupeZooKeeperInstances(instances []InstanceInfo) []InstanceInfo {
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

func sameZooKeeperInstances(left, right []InstanceInfo) bool {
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
