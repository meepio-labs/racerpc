//go:build nacos

// NacosRegistry 适配，依赖 github.com/nacos-group/nacos-sdk-go/v2。
// 默认不编译，需 `go build -tags nacos` 启用。
// 与 Java NacosRegistry 语义对齐：AP 临时实例 / CP 持久实例，list 失败兜底缓存。
package registry

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"

	nacosclient "github.com/nacos-group/nacos-sdk-go/v2/clients/nacos_client"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/common/http_agent"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

const (
	defaultNacosGroup   = "DEFAULT_GROUP"
	defaultNacosCluster = "DEFAULT"
)

var (
	errNacosRegistryClosed     = fmt.Errorf("nacos registry closed")
	errNacosSubscriptionClosed = fmt.Errorf("nacos subscription closed")
)

// NacosRegistry Nacos 注册中心适配。
type NacosRegistry struct {
	naming     naming_client.INamingClient
	group      string
	cluster    string
	ownsClient bool
	mu         sync.RWMutex
	cache      map[string][]InstanceInfo     // serviceKey -> 最近缓存
	groups     map[string]*nacosSubscription // serviceKey -> 共享订阅（监听器组 + 原生订阅状态）
	subs       map[string]func()             // serviceKey -> 原生反订阅函数
	ephemeral  map[string]bool               // instanceKey -> 注册时的一致性语义
	// subMu 串行化原生订阅与退订，避免同一服务键并发创建多个原生订阅。
	subMu sync.Mutex
	// closed 由 subMu 保护；关闭后不再接受新订阅，避免在已关闭的 client 上重建原生订阅。
	closed bool
}

// nacosSubscription 一个服务键上的共享订阅：监听器组 + 原生订阅就绪状态。
// done 在原生订阅建立结束（成功或失败）后关闭，之后的监听器可据此判断能否复用。
type nacosSubscription struct {
	group *listenerGroup
	done  chan struct{}
	err   error
	once  sync.Once
}

// finish 记录订阅结果并唤醒等待者。Close 与原生订阅完成可能同时到达，
// 用 once 保证 done 只关闭一次。
func (s *nacosSubscription) finish(err error) {
	s.once.Do(func() {
		s.err = err
		close(s.done)
	})
}

// NewNacosRegistry 构造。naming 由调用方用 clients.NewNamingClient 创建后注入，
// 这样 registry 包不直接耦合 SDK 初始化逻辑，便于测试。
func NewNacosRegistry(naming naming_client.INamingClient) (*NacosRegistry, error) {
	return NewNacosRegistryWithOptions(naming, defaultNacosGroup, defaultNacosCluster, false)
}

// NewNacosRegistryWithOptions 指定 group / cluster，并声明是否由 registry 关闭 client。
func NewNacosRegistryWithOptions(naming naming_client.INamingClient, group, cluster string, ownsClient bool) (*NacosRegistry, error) {
	if naming == nil {
		return nil, fmt.Errorf("naming client required")
	}
	return &NacosRegistry{
		naming:     naming,
		group:      normalizeNacosName(group, defaultNacosGroup),
		cluster:    normalizeNacosName(cluster, defaultNacosCluster),
		ownsClient: ownsClient,
		cache:      make(map[string][]InstanceInfo),
		groups:     make(map[string]*nacosSubscription),
		subs:       make(map[string]func()),
		ephemeral:  make(map[string]bool),
	}, nil
}

func (r *NacosRegistry) Register(instance InstanceInfo, opts RegisterOptions) error {
	ephemeral := opts.ConsistencyLevel != CP
	_, err := r.naming.RegisterInstance(vo.RegisterInstanceParam{
		ServiceName: instance.ServiceKey,
		GroupName:   r.group,
		Ip:          instance.Host,
		Port:        uint64(instance.Port),
		Weight:      instance.Weight,
		Metadata:    mergeMetadata(instance),
		ClusterName: r.cluster,
		Enable:      true,
		Healthy:     true,
		Ephemeral:   ephemeral,
	})
	if err == nil {
		r.mu.Lock()
		r.ephemeral[instanceKey(instance)] = ephemeral
		r.mu.Unlock()
	}
	return err
}

func (r *NacosRegistry) Unregister(instance InstanceInfo) error {
	key := instanceKey(instance)
	r.mu.RLock()
	ephemeral, ok := r.ephemeral[key]
	r.mu.RUnlock()
	if !ok {
		ephemeral = true
	}
	_, err := r.naming.DeregisterInstance(vo.DeregisterInstanceParam{
		ServiceName: instance.ServiceKey,
		GroupName:   r.group,
		Ip:          instance.Host,
		Port:        uint64(instance.Port),
		Cluster:     r.cluster,
		Ephemeral:   ephemeral,
	})
	r.mu.Lock()
	delete(r.cache, instance.ServiceKey)
	delete(r.ephemeral, key)
	r.mu.Unlock()
	return err
}

func (r *NacosRegistry) Subscribe(serviceKey string, opts SubscribeOptions, listener NotifyListener) error {
	_, err := r.SubscribeWithHandle(serviceKey, opts, listener)
	return err
}

// SubscribeWithHandle 挂载监听器并返回精确退订句柄。同一服务键只创建一份
// Nacos 原生订阅，事件扇出给全部本地监听器。
func (r *NacosRegistry) SubscribeWithHandle(serviceKey string, opts SubscribeOptions, listener NotifyListener) (Subscription, error) {
	if strings.TrimSpace(serviceKey) == "" {
		return nil, fmt.Errorf("nacos subscribe serviceKey required")
	}
	if listener == nil {
		return nil, fmt.Errorf("nacos subscribe listener required")
	}
	r.subMu.Lock()
	if r.closed {
		r.subMu.Unlock()
		return nil, errNacosRegistryClosed
	}
	sub := r.groups[serviceKey]
	first := sub == nil
	if first {
		sub = &nacosSubscription{group: newListenerGroup(), done: make(chan struct{})}
		r.groups[serviceKey] = sub
	}
	id, snapshot, hasSnapshot := sub.group.add(listener)
	r.subMu.Unlock()
	if !first {
		// 等首个订阅者完成原生订阅，避免把失败当成成功返回给后加入的监听器。
		<-sub.done
		if sub.err != nil {
			return nil, sub.err
		}
		if hasSnapshot {
			notifyListener(listener, serviceKey, snapshot)
		}
		return newSubscription(func() { r.unsubscribeOne(serviceKey, id) }), nil
	}

	param := &vo.SubscribeParam{
		ServiceName: serviceKey,
		GroupName:   r.group,
		Clusters:    r.clusters(),
		SubscribeCallback: func(services []model.Instance, err error) {
			if err != nil {
				return
			}
			infos := convertNacos(services, serviceKey)
			r.mu.Lock()
			r.cache[serviceKey] = infos
			r.mu.Unlock()
			sub.group.publish(serviceKey, infos)
		},
	}
	// nacos-sdk-go 在 NotLoadCacheAtStart 时会同步回调，调用原生订阅时不能持有
	// subMu，否则监听器内退订会与订阅锁互等。
	subscribeErr := r.naming.Subscribe(param)
	r.subMu.Lock()
	current := r.groups[serviceKey] == sub
	closed := r.closed
	if subscribeErr != nil {
		if current {
			delete(r.groups, serviceKey)
		}
	} else if current {
		r.subs[serviceKey] = func() { _ = r.naming.Unsubscribe(param) }
	}
	sub.finish(subscribeErr)
	r.subMu.Unlock()
	if subscribeErr != nil {
		return nil, subscribeErr
	}
	if !current {
		// 原生订阅建立期间监听器已全部退订，回收刚建立的订阅。
		_ = r.naming.Unsubscribe(param)
		if closed {
			return nil, errNacosRegistryClosed
		}
		return nil, errNacosSubscriptionClosed
	}
	if hasSnapshot {
		notifyListener(listener, serviceKey, snapshot)
	}
	return newSubscription(func() { r.unsubscribeOne(serviceKey, id) }), nil
}

func (r *NacosRegistry) Unsubscribe(serviceKey string) {
	r.subMu.Lock()
	unsubscribe := r.subs[serviceKey]
	sub := r.groups[serviceKey]
	delete(r.subs, serviceKey)
	delete(r.groups, serviceKey)
	r.subMu.Unlock()
	if sub != nil {
		// 原生订阅可能仍在建立，先唤醒并发订阅者，避免它们无期限等待。
		sub.finish(errNacosSubscriptionClosed)
	}
	if unsubscribe != nil {
		unsubscribe()
	}
}

// unsubscribeOne 只移除一个监听器；最后一个监听器移除后才停止原生订阅。
func (r *NacosRegistry) unsubscribeOne(serviceKey string, id uint64) {
	r.subMu.Lock()
	sub := r.groups[serviceKey]
	if sub == nil {
		r.subMu.Unlock()
		return
	}
	if sub.group.remove(id) > 0 {
		r.subMu.Unlock()
		return
	}
	delete(r.groups, serviceKey)
	unsubscribe := r.subs[serviceKey]
	delete(r.subs, serviceKey)
	r.subMu.Unlock()
	if unsubscribe != nil {
		unsubscribe()
	}
}

func (r *NacosRegistry) List(serviceKey string) []InstanceInfo {
	instances, err := r.naming.SelectInstances(vo.SelectInstancesParam{
		ServiceName: serviceKey,
		GroupName:   r.group,
		Clusters:    r.clusters(),
		HealthyOnly: true,
	})
	if err != nil {
		// 兜底缓存
		r.mu.RLock()
		cached := r.cache[serviceKey]
		r.mu.RUnlock()
		if cached != nil {
			return cached
		}
		return []InstanceInfo{}
	}
	infos := convertNacos(instances, serviceKey)
	r.mu.Lock()
	r.cache[serviceKey] = infos
	r.mu.Unlock()
	return infos
}

func (r *NacosRegistry) Close() {
	r.subMu.Lock()
	if r.closed {
		r.subMu.Unlock()
		return
	}
	r.closed = true
	r.mu.Lock()
	subs := make([]func(), 0, len(r.subs))
	for _, unsubscribe := range r.subs {
		subs = append(subs, unsubscribe)
	}
	groups := r.groups
	r.subs = make(map[string]func())
	r.cache = make(map[string][]InstanceInfo)
	r.groups = make(map[string]*nacosSubscription)
	r.ephemeral = make(map[string]bool)
	r.mu.Unlock()
	r.subMu.Unlock()
	for _, sub := range groups {
		sub.finish(errNacosRegistryClosed)
	}
	for _, unsubscribe := range subs {
		unsubscribe()
	}
	if r.ownsClient {
		r.naming.CloseClient()
	}
}

func (r *NacosRegistry) clusters() []string {
	if r.cluster == "" {
		return nil
	}
	return []string{r.cluster}
}

func convertNacos(instances []model.Instance, serviceKey string) []InstanceInfo {
	out := make([]InstanceInfo, 0, len(instances))
	for _, ins := range instances {
		info := InstanceInfo{
			ServiceKey: serviceKey,
			Host:       ins.Ip,
			Port:       int(ins.Port),
			Weight:     ins.Weight,
			Metadata:   ins.Metadata,
		}
		if t, ok := ins.Metadata["transportType"]; ok {
			info.TransportType = t
		}
		out = append(out, info)
	}
	return out
}

func mergeMetadata(instance InstanceInfo) map[string]string {
	meta := make(map[string]string)
	if instance.TransportType != "" {
		meta["transportType"] = instance.TransportType
	}
	for k, v := range instance.Metadata {
		meta[k] = v
	}
	return meta
}

func instanceKey(instance InstanceInfo) string {
	return instance.ServiceKey + "@" + instance.Address()
}

func normalizeNacosName(value, fallback string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return fallback
	}
	return value
}

func nacosGroup(config RegistryConfig) string {
	return normalizeNacosName(extraValue(config.Extra, "group", "groupName"), defaultNacosGroup)
}

func nacosCluster(config RegistryConfig) string {
	return normalizeNacosName(extraValue(config.Extra, "cluster", "clusterName"), defaultNacosCluster)
}

func extraValue(extra map[string]string, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(extra[key]); value != "" {
			return value
		}
	}
	return ""
}

// NacosRegistryFactory Nacos Registry 工厂。
type NacosRegistryFactory struct {
	NewNaming func(config RegistryConfig) (naming_client.INamingClient, error)
}

func (f *NacosRegistryFactory) Create(config RegistryConfig) (Registry, error) {
	if f == nil {
		return nil, fmt.Errorf("nacos registry factory is nil")
	}
	var (
		naming     naming_client.INamingClient
		err        error
		ownsClient bool
	)
	if f.NewNaming != nil {
		naming, err = f.NewNaming(config)
	} else {
		naming, err = NewNacosNamingClient(config)
		ownsClient = true
	}
	if err != nil {
		return nil, err
	}
	return NewNacosRegistryWithOptions(naming, nacosGroup(config), nacosCluster(config), ownsClient)
}

func (f *NacosRegistryFactory) Type() string { return "nacos" }

// NewNacosNamingClient 从 RegistryConfig 创建默认 Nacos naming client。
// 地址支持逗号分隔的 host:port 列表，并允许每项带 http:// 或 https:// 前缀。
func NewNacosNamingClient(config RegistryConfig) (naming_client.INamingClient, error) {
	servers, err := parseNacosServers(config.Address)
	if err != nil {
		return nil, err
	}
	clientConfig := constant.NewClientConfig(
		constant.WithNamespaceId(strings.TrimSpace(config.Namespace)),
		constant.WithUsername(strings.TrimSpace(config.Username)),
		constant.WithPassword(config.Password),
	)
	if logDir := strings.TrimSpace(config.Extra["logDir"]); logDir != "" {
		clientConfig.LogDir = logDir
	}
	if cacheDir := strings.TrimSpace(config.Extra["cacheDir"]); cacheDir != "" {
		clientConfig.CacheDir = cacheDir
	}
	client := &nacosclient.NacosClient{}
	if err := client.SetClientConfig(*clientConfig); err != nil {
		return nil, err
	}
	if err := client.SetServerConfig(servers); err != nil {
		return nil, err
	}
	if err := client.SetHttpAgent(&http_agent.HttpAgent{TlsConfig: clientConfig.TLSCfg}); err != nil {
		return nil, err
	}
	return naming_client.NewNamingClient(client)
}

func parseNacosServers(address string) ([]constant.ServerConfig, error) {
	entries := strings.Split(address, ",")
	servers := make([]constant.ServerConfig, 0, len(entries))
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		scheme := "http"
		if strings.HasPrefix(entry, "http://") {
			entry = strings.TrimPrefix(entry, "http://")
		} else if strings.HasPrefix(entry, "https://") {
			entry = strings.TrimPrefix(entry, "https://")
			scheme = "https"
		}
		host, portText, err := net.SplitHostPort(entry)
		if err != nil {
			host = entry
			portText = "8848"
		}
		if strings.TrimSpace(host) == "" {
			return nil, fmt.Errorf("invalid nacos address %q", entry)
		}
		port, err := strconv.ParseUint(portText, 10, 64)
		if err != nil || port == 0 {
			return nil, fmt.Errorf("invalid nacos port in %q", entry)
		}
		servers = append(servers, *constant.NewServerConfig(host, port, constant.WithScheme(scheme)))
	}
	if len(servers) == 0 {
		return nil, fmt.Errorf("nacos address required")
	}
	return servers, nil
}
