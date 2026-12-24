package registry

import "sync"

// listenerGroup 管理单个服务键上的监听器集合。Go 的函数值不可比较，
// 因此每个监听器分配递增 ID，退订时按 ID 精确移除；底层注册中心订阅
// 由所属 Registry 在最后一个监听器移除后关闭。
type listenerGroup struct {
	mu        sync.Mutex
	nextID    uint64
	listeners map[uint64]NotifyListener
	notified  bool
	last      []InstanceInfo
}

func newListenerGroup() *listenerGroup {
	return &listenerGroup{listeners: make(map[uint64]NotifyListener)}
}

// add 注册监听器。若该服务键已有快照，返回快照供调用方立即回调新监听器。
func (g *listenerGroup) add(listener NotifyListener) (uint64, []InstanceInfo, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.nextID++
	id := g.nextID
	g.listeners[id] = listener
	if g.notified {
		return id, copyInstances(g.last), true
	}
	return id, nil, false
}

// remove 移除监听器并返回剩余数量。
func (g *listenerGroup) remove(id uint64) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.listeners, id)
	return len(g.listeners)
}

// publish 在实例列表变化时扇出给全部监听器；相同快照不重复回调。
func (g *listenerGroup) publish(serviceKey string, instances []InstanceInfo) {
	g.mu.Lock()
	if g.notified && sameInstanceList(g.last, instances) {
		g.mu.Unlock()
		return
	}
	g.last = copyInstances(instances)
	g.notified = true
	listeners := make([]NotifyListener, 0, len(g.listeners))
	for _, listener := range g.listeners {
		listeners = append(listeners, listener)
	}
	g.mu.Unlock()
	for _, listener := range listeners {
		notifyListener(listener, serviceKey, instances)
	}
}

func (g *listenerGroup) size() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.listeners)
}

func notifyListener(listener NotifyListener, serviceKey string, instances []InstanceInfo) {
	defer func() { _ = recover() }()
	listener(serviceKey, copyInstances(instances))
}

func sameInstanceList(left, right []InstanceInfo) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].ServiceKey != right[i].ServiceKey ||
			left[i].Host != right[i].Host ||
			left[i].Port != right[i].Port ||
			left[i].TransportType != right[i].TransportType ||
			left[i].Weight != right[i].Weight ||
			!sameMetadata(left[i].Metadata, right[i].Metadata) {
			return false
		}
	}
	return true
}

func sameMetadata(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}
