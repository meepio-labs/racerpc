// Package client 提供基于 Registry 的集群客户端：服务发现 + 轮询负载均衡 + 连接池。
package client

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/meepio-labs/racerpc/racerpc-go/registry"
	"google.golang.org/protobuf/proto"
)

// ClusterClient 基于 Registry 的集群客户端。
//
// 订阅 Registry 实例变更，维护 serviceKey -> []*Client 连接池，
// Call 时按轮询策略选一个实例转发。实例下线时关闭对应连接。
type ClusterClient struct {
	registry registry.Registry
	config Config

	mu       sync.RWMutex
	pools    map[string][]*Client // serviceKey -> 连接池（与 instances 顺序对齐)
	instances map[string][]registry.InstanceInfo
	rr       map[string]*uint64 // serviceKey -> 轮询计数器
	closed   atomic.Bool
}

// NewClusterClient 构造集群客户端。需在调用 Call 前对每个 serviceKey 调 Subscribe。
func NewClusterClient(reg registry.Registry) *ClusterClient {
	return NewClusterClientWithConfig(reg, Config{AutoReconnect: true})
}

// NewClusterClientWithConfig applies the supplied transport settings to discovered instances.
func NewClusterClientWithConfig(reg registry.Registry, config Config) *ClusterClient {
	return &ClusterClient{
		config:    config,
		registry:  reg,
		pools:     make(map[string][]*Client),
		instances: make(map[string][]registry.InstanceInfo),
		rr:        make(map[string]*uint64),
	}
}

// Subscribe 订阅服务实例变更，自动维护连接池。
func (c *ClusterClient) Subscribe(serviceKey string) error {
	var rr uint64
	c.mu.Lock()
	c.rr[serviceKey] = &rr
	c.mu.Unlock()

	return c.registry.Subscribe(serviceKey, registry.SubscribeOptions{ConsistencyLevel: registry.AP},
		func(svc string, insts []registry.InstanceInfo) {
			c.onInstances(svc, insts)
		})
}

func (c *ClusterClient) onInstances(serviceKey string, insts []registry.InstanceInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	native := make([]registry.InstanceInfo, 0, len(insts))
	for _, instance := range insts {
		if instance.TransportType == "" || instance.TransportType == "native" {
			native = append(native, instance)
		}
	}
	insts = native
	old := c.pools[serviceKey]
	// 关闭已不在新列表的连接
	newAddrSet := make(map[string]bool, len(insts))
	for _, ins := range insts {
		newAddrSet[ins.Address()] = true
	}
	for _, cli := range old {
		if !newAddrSet[cli.addr] {
			_ = cli.Close()
		}
	}
	// 复用仍在新列表的连接，按 insts 顺序重建池
	newPool := make([]*Client, 0, len(insts))
	existing := make(map[string]*Client, len(old))
	for _, cli := range old {
		existing[cli.addr] = cli
	}
	for _, ins := range insts {
		if cli, ok := existing[ins.Address()]; ok {
			newPool = append(newPool, cli)
		} else {
			cli, err := DialWithConfig(ins.Address(), c.config)
			if err != nil {
				// 连接失败跳过，由后续调用发现无可用实例
				continue
			}
			newPool = append(newPool, cli)
		}
	}
	c.pools[serviceKey] = newPool
	c.instances[serviceKey] = insts
}

// Call 集群调用：轮询选实例，转发到底层 Client.Call。
func (c *ClusterClient) Call(serviceKey, methodName string, args []proto.Message, out proto.Message) error {
	if c.closed.Load() {
		return errors.New("cluster client closed")
	}
	c.mu.RLock()
	pool := c.pools[serviceKey]
	counter := c.rr[serviceKey]
	c.mu.RUnlock()
	if len(pool) == 0 {
		return fmt.Errorf("no available instance for %s", serviceKey)
	}
	idx := int(atomic.AddUint64(counter, 1)-1) % len(pool)
	cli := pool[idx]
	if cli == nil {
		return fmt.Errorf("instance at index %d is nil for %s", idx, serviceKey)
	}
	return cli.Call(serviceKey, methodName, args, out)
}

// Close 关闭所有连接与订阅。
func (c *ClusterClient) Close() {
	if c.closed.Swap(true) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for svc, pool := range c.pools {
		for _, cli := range pool {
			_ = cli.Close()
		}
		delete(c.pools, svc)
	}
}
