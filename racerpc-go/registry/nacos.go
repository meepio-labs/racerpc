//go:build nacos

// NacosRegistry 适配，依赖 github.com/nacos-group/nacos-sdk-go/v2。
// 默认不编译，需 `go build -tags nacos` 启用。
// 与 Java NacosRegistry 语义对齐：AP 临时实例 / CP 持久实例，list 失败兜底缓存。
package registry

import (
	"fmt"
	"sync"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// NacosRegistry Nacos 注册中心适配。
type NacosRegistry struct {
	naming    naming_client.INamingClient
	mu        sync.RWMutex
	cache     map[string][]InstanceInfo                  // serviceKey -> 最近缓存
	listeners map[string]func(svc string, insts []InstanceInfo)
	subs      map[string]func()                          // serviceKey -> 反注册函数
}

// NewNacosRegistry 构造。naming 由调用方用 clients.NewNamingClient 创建后注入，
// 这样 registry 包不直接耦合 SDK 初始化逻辑，便于测试。
func NewNacosRegistry(naming naming_client.INamingClient) (*NacosRegistry, error) {
	if naming == nil {
		return nil, fmt.Errorf("naming client required")
	}
	return &NacosRegistry{
		naming:    naming,
		cache:     make(map[string][]InstanceInfo),
		listeners: make(map[string]func(svc string, insts []InstanceInfo)),
		subs:      make(map[string]func()),
	}, nil
}

func (r *NacosRegistry) Register(instance InstanceInfo, opts RegisterOptions) error {
	ephemeral := opts.ConsistencyLevel != CP
	_, err := r.naming.RegisterInstance(vo.RegisterInstanceParam{
		ServiceName: instance.ServiceKey,
		Ip:          instance.Host,
		Port:        uint64(instance.Port),
		Weight:      instance.Weight,
		Metadata:    mergeMetadata(instance),
		Enable:      true,
		Healthy:     true,
		Ephemeral:   ephemeral,
	})
	return err
}

func (r *NacosRegistry) Unregister(instance InstanceInfo) error {
	_, err := r.naming.DeregisterInstance(vo.DeregisterInstanceParam{
		ServiceName: instance.ServiceKey,
		Ip:          instance.Host,
		Port:        uint64(instance.Port),
	})
	r.mu.Lock()
	delete(r.cache, instance.ServiceKey)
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
	err := r.naming.Subscribe(&vo.SubscribeParam{
		ServiceName: serviceKey,
		SubscribeCallback: func(services []model.Instance, err error) {
			if err != nil {
				return
			}
			cb(serviceKey, services)
		},
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.listeners[serviceKey] = listener
	r.mu.Unlock()
	return nil
}

func (r *NacosRegistry) Unsubscribe(serviceKey string) {
	_ = r.naming.Unsubscribe(&vo.SubscribeParam{ServiceName: serviceKey})
	r.mu.Lock()
	delete(r.listeners, serviceKey)
	r.mu.Unlock()
}

func (r *NacosRegistry) List(serviceKey string) []InstanceInfo {
	instances, err := r.naming.SelectInstances(vo.SelectInstancesParam{
		ServiceName: serviceKey,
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
	// SDK 关闭由创建方负责，这里清理本地状态
	r.mu.Lock()
	r.cache = make(map[string][]InstanceInfo)
	r.listeners = make(map[string]func(svc string, insts []InstanceInfo))
	r.mu.Unlock()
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

// NacosRegistryFactory Nacos Registry 工厂。
type NacosRegistryFactory struct {
	NewNaming func(config RegistryConfig) (naming_client.INamingClient, error)
}

func (f *NacosRegistryFactory) Create(config RegistryConfig) (Registry, error) {
	naming, err := f.NewNaming(config)
	if err != nil {
		return nil, err
	}
	return NewNacosRegistry(naming)
}

func (f *NacosRegistryFactory) Type() string { return "nacos" }
