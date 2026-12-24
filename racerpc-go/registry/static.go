package registry

import (
	"fmt"
	"sync"
)

// StaticRegistry 进程内静态注册中心：用于开发联调与单元测试，不依赖外部 Nacos。
// 与 Java StaticRegistry 语义对齐：register/unregister/subscribe/list，list 失败兜底缓存。
type StaticRegistry struct {
	mu        sync.RWMutex
	store     map[string][]InstanceInfo
	listeners map[string]*listenerGroup
}

// NewStaticRegistry 构造进程内注册中心。
func NewStaticRegistry() *StaticRegistry {
	return &StaticRegistry{
		store:     make(map[string][]InstanceInfo),
		listeners: make(map[string]*listenerGroup),
	}
}

func (r *StaticRegistry) Register(instance InstanceInfo, opts RegisterOptions) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	list := r.store[instance.ServiceKey]
	if !contains(list, instance) {
		list = append(list, instance)
		r.store[instance.ServiceKey] = list
	}
	r.notifyLocked(instance.ServiceKey, list)
	return nil
}

func (r *StaticRegistry) Unregister(instance InstanceInfo) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	list := r.store[instance.ServiceKey]
	if list == nil {
		return nil
	}
	filtered := list[:0]
	for _, i := range list {
		if i.Address() != instance.Address() {
			filtered = append(filtered, i)
		}
	}
	r.store[instance.ServiceKey] = filtered
	r.notifyLocked(instance.ServiceKey, filtered)
	return nil
}

func (r *StaticRegistry) Subscribe(serviceKey string, opts SubscribeOptions, listener NotifyListener) error {
	_, err := r.SubscribeWithHandle(serviceKey, opts, listener)
	return err
}

// SubscribeWithHandle 挂载监听器并返回精确退订句柄。同一服务键的多个监听器
// 共享一份本地实例列表，退订一个监听器不影响其他监听器。
func (r *StaticRegistry) SubscribeWithHandle(serviceKey string, opts SubscribeOptions, listener NotifyListener) (Subscription, error) {
	if listener == nil {
		return nil, fmt.Errorf("static subscribe listener required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	group := r.listeners[serviceKey]
	if group == nil {
		group = newListenerGroup()
		r.listeners[serviceKey] = group
	}
	id, _, _ := group.add(listener)
	if current := r.store[serviceKey]; current != nil {
		notifyListener(listener, serviceKey, current)
	}
	return newSubscription(func() { r.unsubscribeListener(serviceKey, id) }), nil
}

func (r *StaticRegistry) Unsubscribe(serviceKey string) {
	r.mu.Lock()
	delete(r.listeners, serviceKey)
	r.mu.Unlock()
}

func (r *StaticRegistry) unsubscribeListener(serviceKey string, id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	group := r.listeners[serviceKey]
	if group == nil {
		return
	}
	if group.remove(id) == 0 {
		delete(r.listeners, serviceKey)
	}
}

func (r *StaticRegistry) List(serviceKey string) []InstanceInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := r.store[serviceKey]
	if list == nil {
		return []InstanceInfo{}
	}
	return copyInstances(list)
}

func (r *StaticRegistry) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.store = make(map[string][]InstanceInfo)
	r.listeners = make(map[string]*listenerGroup)
}

func (r *StaticRegistry) notifyLocked(serviceKey string, instances []InstanceInfo) {
	group := r.listeners[serviceKey]
	if group == nil {
		return
	}
	group.publish(serviceKey, instances)
}

func contains(list []InstanceInfo, instance InstanceInfo) bool {
	for _, i := range list {
		if i.Address() == instance.Address() {
			return true
		}
	}
	return false
}

func copyInstances(in []InstanceInfo) []InstanceInfo {
	out := make([]InstanceInfo, len(in))
	copy(out, in)
	return out
}
