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

// NacosRegistry Nacos 注册中心适配。
type NacosRegistry struct {
	naming     naming_client.INamingClient
	group      string
	cluster    string
	ownsClient bool
	mu         sync.RWMutex
	cache      map[string][]InstanceInfo // serviceKey -> 最近缓存
	listeners  map[string]func(svc string, insts []InstanceInfo)
	subs       map[string]func() // serviceKey -> 反注册函数
	ephemeral  map[string]bool   // instanceKey -> 注册时的一致性语义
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
		listeners:  make(map[string]func(svc string, insts []InstanceInfo)),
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
	cb := func(svc string, insts []model.Instance) {
		infos := convertNacos(insts, svc)
		r.mu.Lock()
		r.cache[svc] = infos
		r.mu.Unlock()
		listener(svc, infos)
	}
	param := &vo.SubscribeParam{
		ServiceName: serviceKey,
		GroupName:   r.group,
		Clusters:    r.clusters(),
		SubscribeCallback: func(services []model.Instance, err error) {
			if err != nil {
				return
			}
			cb(serviceKey, services)
		},
	}
	err := r.naming.Subscribe(param)
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.listeners[serviceKey] = listener
	r.subs[serviceKey] = func() { _ = r.naming.Unsubscribe(param) }
	r.mu.Unlock()
	return nil
}

func (r *NacosRegistry) Unsubscribe(serviceKey string) {
	r.mu.Lock()
	unsubscribe := r.subs[serviceKey]
	delete(r.subs, serviceKey)
	delete(r.listeners, serviceKey)
	r.mu.Unlock()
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
	r.mu.Lock()
	subs := make([]func(), 0, len(r.subs))
	for _, unsubscribe := range r.subs {
		subs = append(subs, unsubscribe)
	}
	r.subs = make(map[string]func())
	r.cache = make(map[string][]InstanceInfo)
	r.listeners = make(map[string]func(svc string, insts []InstanceInfo))
	r.ephemeral = make(map[string]bool)
	r.mu.Unlock()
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
