// Package client provides a registry-backed cluster client: discovery,
// load balancing, failover, and per-instance connection reuse.
package client

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/meepio-labs/racerpc/racerpc-go/registry"
	"google.golang.org/protobuf/proto"
)

// ClusterOptions controls instance selection. LoadBalance defaults to random.
// Retries only take effect when a call is marked idempotent, matching Java
// failover semantics; Call is fail-fast by default.
type ClusterOptions struct {
	LoadBalance string
	Retries     int
	Idempotent  bool
}

// CallOptions overrides retry behavior for one logical cluster call.
type CallOptions struct {
	Retries    int
	Idempotent bool
}

// ClusterClient subscribes to a registry and keeps one native connection per
// discovered instance. It selects an instance for every logical call.
type ClusterClient struct {
	registry   registry.Registry
	config     Config
	balancer   loadBalancer
	retries    int
	idempotent bool

	mu        sync.RWMutex
	pools     map[string][]clusterEndpoint
	instances map[string][]registry.InstanceInfo
	// subscribed 记录本客户端发起的订阅，Close 时逐个退订。
	// 订阅由 ClusterClient 自己发起，调用方拿不到句柄，因此必须由这里负责回收。
	subscribed []string
	closed     atomic.Bool
}

// NewClusterClient constructs a cluster client with weighted-random selection
// and automatic reconnect enabled for each discovered instance.
func NewClusterClient(reg registry.Registry) *ClusterClient {
	return NewClusterClientWithOptions(reg, Config{AutoReconnect: true}, ClusterOptions{})
}

// NewClusterClientWithConfig applies transport settings to discovered instances.
// Selection defaults to weighted random.
func NewClusterClientWithConfig(reg registry.Registry, config Config) *ClusterClient {
	return NewClusterClientWithOptions(reg, config, ClusterOptions{})
}

// NewClusterClientWithOptions applies both transport and selection settings.
func NewClusterClientWithOptions(reg registry.Registry, config Config, options ClusterOptions) *ClusterClient {
	retries := options.Retries
	if retries < 0 {
		retries = 0
	}
	return &ClusterClient{
		config:     config,
		registry:   reg,
		balancer:   newLoadBalancer(options.LoadBalance, config.Logger),
		retries:    retries,
		idempotent: options.Idempotent,
		pools:      make(map[string][]clusterEndpoint),
		instances:  make(map[string][]registry.InstanceInfo),
	}
}

// Subscribe starts discovery for a service key and maintains its connection pool.
func (c *ClusterClient) Subscribe(serviceKey string) error {
	if c.closed.Load() {
		return errors.New("cluster client closed")
	}
	c.mu.Lock()
	for _, key := range c.subscribed {
		if key == serviceKey {
			c.mu.Unlock()
			return nil
		}
	}
	c.subscribed = append(c.subscribed, serviceKey)
	c.mu.Unlock()

	err := c.registry.Subscribe(serviceKey, registry.SubscribeOptions{ConsistencyLevel: registry.AP},
		func(svc string, insts []registry.InstanceInfo) {
			c.onInstances(svc, insts)
		})
	if err != nil {
		c.mu.Lock()
		c.removeSubscribedLocked(serviceKey)
		c.mu.Unlock()
	}
	return err
}

func (c *ClusterClient) onInstances(serviceKey string, insts []registry.InstanceInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		// 关闭后仍可能收到在途推送：直接丢弃，避免重新建连泄漏连接。
		return
	}
	native := make([]registry.InstanceInfo, 0, len(insts))
	for _, instance := range insts {
		if instance.TransportType == "" || instance.TransportType == "native" {
			native = append(native, instance)
		}
	}
	old := c.pools[serviceKey]
	newAddrSet := make(map[string]bool, len(native))
	for _, instance := range native {
		newAddrSet[instance.Address()] = true
	}
	existing := make(map[string]*Client, len(old))
	for _, endpoint := range old {
		if !newAddrSet[endpoint.instance.Address()] {
			_ = endpoint.client.Close()
			continue
		}
		existing[endpoint.instance.Address()] = endpoint.client
	}
	newPool := make([]clusterEndpoint, 0, len(native))
	for _, instance := range native {
		cli := existing[instance.Address()]
		if cli == nil {
			var err error
			cli, err = DialWithConfig(instance.Address(), c.config)
			if err != nil {
				// A failed instance is skipped; discovery will retry on the next update.
				continue
			}
		}
		newPool = append(newPool, clusterEndpoint{instance: instance, client: cli})
	}
	c.pools[serviceKey] = newPool
	c.instances[serviceKey] = append([]registry.InstanceInfo(nil), native...)
}

// Call performs one fail-fast cluster call using the configured strategy.
func (c *ClusterClient) Call(serviceKey, methodName string, args []proto.Message, out proto.Message) error {
	return c.CallWithOptions(serviceKey, methodName, args, out,
		CallOptions{Retries: c.retries, Idempotent: c.idempotent})
}

// CallWithOptions performs one logical cluster call. Retries are used only when
// the call is marked idempotent and the failure is a network or timeout error.
func (c *ClusterClient) CallWithOptions(serviceKey, methodName string, args []proto.Message,
	out proto.Message, options CallOptions) error {
	if c.closed.Load() {
		return errors.New("cluster client closed")
	}
	c.mu.RLock()
	pool := append([]clusterEndpoint(nil), c.pools[serviceKey]...)
	c.mu.RUnlock()
	if len(pool) == 0 {
		return fmt.Errorf("no available instance for %s", serviceKey)
	}

	retries := options.Retries
	if retries < 0 || !options.Idempotent {
		retries = 0
	}
	inv := invocation{serviceKey: serviceKey, methodName: methodName, args: args}
	attempted := make(map[string]bool, len(pool))
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		if len(attempted) >= len(pool) {
			clear(attempted)
		}
		candidates := make([]clusterEndpoint, 0, len(pool))
		for _, endpoint := range pool {
			if !attempted[endpoint.instance.Address()] {
				candidates = append(candidates, endpoint)
			}
		}
		index := c.balancer.selectIndex(candidates, inv)
		if index < 0 || index >= len(candidates) {
			if lastErr != nil {
				return lastErr
			}
			return fmt.Errorf("no available instance for %s", serviceKey)
		}
		endpoint := candidates[index]
		attempted[endpoint.instance.Address()] = true
		c.balancer.onCallStart(endpoint, inv)
		err := endpoint.client.Call(serviceKey, methodName, args, out)
		c.balancer.onCallEnd(endpoint, inv)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == retries || !isRetryable(err) {
			return err
		}
	}
	return lastErr
}

func isRetryable(err error) bool {
	var timeout *TimeoutError
	if errors.As(err, &timeout) {
		return true
	}
	var rpcErr *RpcError
	if errors.As(err, &rpcErr) {
		return rpcErr.Code == "NETWORK" || rpcErr.Code == "TIMEOUT"
	}
	return false
}

// Close unsubscribes every service key this client subscribed to, then closes
// all pooled connections. Later registry pushes are ignored.
func (c *ClusterClient) Close() {
	if c.closed.Swap(true) {
		return
	}
	c.mu.Lock()
	subscribed := c.subscribed
	c.subscribed = nil
	c.mu.Unlock()
	for _, serviceKey := range subscribed {
		c.registry.Unsubscribe(serviceKey)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for serviceKey, pool := range c.pools {
		for _, endpoint := range pool {
			_ = endpoint.client.Close()
		}
		delete(c.pools, serviceKey)
	}
}

func (c *ClusterClient) removeSubscribedLocked(serviceKey string) {
	for i, key := range c.subscribed {
		if key == serviceKey {
			c.subscribed = append(c.subscribed[:i], c.subscribed[i+1:]...)
			return
		}
	}
}
