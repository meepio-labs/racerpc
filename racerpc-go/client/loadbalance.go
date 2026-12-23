package client

import (
	"crypto/md5"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/meepio-labs/racerpc/racerpc-go/registry"
	"google.golang.org/protobuf/proto"
)

// Supported cluster load-balance strategies. Names are case-insensitive.
const (
	LoadBalanceRandom         = "random"
	LoadBalanceRoundRobin     = "roundrobin"
	LoadBalanceLeastActive    = "leastactive"
	LoadBalanceConsistentHash = "consistenthash"
)

const consistentHashReplicas = 160

// invocation carries the fields a selector needs. Arguments are used only by
// consistent hashing, which keeps the same arguments on the same instance.
type invocation struct {
	serviceKey string
	methodName string
	args       []proto.Message
}

func (i invocation) hashKey() string {
	var b strings.Builder
	b.WriteString(i.methodName)
	for _, arg := range i.args {
		if arg == nil {
			b.WriteString("|nil")
			continue
		}
		b.WriteString("|")
		b.WriteString(fmt.Sprintf("%T", arg))
		b.WriteString(":")
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(arg)
		if err != nil {
			b.WriteString(fmt.Sprintf("%v", arg))
			continue
		}
		b.Write(data)
	}
	return b.String()
}

type clusterEndpoint struct {
	instance registry.InstanceInfo
	client   *Client
}

type loadBalancer interface {
	selectIndex(endpoints []clusterEndpoint, inv invocation) int
	onCallStart(endpoint clusterEndpoint, inv invocation)
	onCallEnd(endpoint clusterEndpoint, inv invocation)
	typeName() string
}

func newLoadBalancer(name string, logger *slog.Logger) loadBalancer {
	normalized := strings.ToLower(strings.TrimSpace(name))
	if normalized == "" {
		normalized = LoadBalanceRandom
	}
	switch normalized {
	case LoadBalanceRandom:
		return &randomLoadBalance{}
	case LoadBalanceRoundRobin:
		return &roundRobinLoadBalance{counters: make(map[string]*uint64)}
	case LoadBalanceLeastActive:
		return &leastActiveLoadBalance{
			active: make(map[string]int64),
		}
	case LoadBalanceConsistentHash:
		return &consistentHashLoadBalance{rings: make(map[string]*hashRing)}
	default:
		if logger != nil {
			logger.Warn("unknown load balance strategy, falling back to random",
				"strategy", name, "fallback", LoadBalanceRandom)
		}
		return &randomLoadBalance{}
	}
}

type randomLoadBalance struct{}

func (r *randomLoadBalance) selectIndex(endpoints []clusterEndpoint, _ invocation) int {
	return weightedRandomIndex(endpoints)
}

func (r *randomLoadBalance) onCallStart(clusterEndpoint, invocation) {}
func (r *randomLoadBalance) onCallEnd(clusterEndpoint, invocation)   {}
func (r *randomLoadBalance) typeName() string                        { return LoadBalanceRandom }

func weightedRandomIndex(endpoints []clusterEndpoint) int {
	if len(endpoints) == 0 {
		return -1
	}
	if len(endpoints) == 1 {
		return 0
	}
	total := 0.0
	first := weightOf(endpoints[0].instance)
	sameWeight := true
	for _, endpoint := range endpoints {
		weight := weightOf(endpoint.instance)
		total += weight
		if weight != first {
			sameWeight = false
		}
	}
	if total <= 0 || sameWeight {
		return rand.Intn(len(endpoints))
	}
	offset := rand.Float64() * total
	for i, endpoint := range endpoints {
		offset -= weightOf(endpoint.instance)
		if offset < 0 {
			return i
		}
	}
	return len(endpoints) - 1
}

func weightOf(instance registry.InstanceInfo) float64 {
	if instance.Weight < 0 {
		return 0
	}
	return instance.Weight
}

type roundRobinLoadBalance struct {
	mu       sync.Mutex
	counters map[string]*uint64
}

func (r *roundRobinLoadBalance) selectIndex(endpoints []clusterEndpoint, inv invocation) int {
	if len(endpoints) == 0 {
		return -1
	}
	r.mu.Lock()
	counter := r.counters[inv.serviceKey]
	if counter == nil {
		var value uint64
		counter = &value
		r.counters[inv.serviceKey] = counter
	}
	next := atomic.AddUint64(counter, 1) - 1
	r.mu.Unlock()
	return int(next % uint64(len(endpoints)))
}

func (r *roundRobinLoadBalance) onCallStart(clusterEndpoint, invocation) {}
func (r *roundRobinLoadBalance) onCallEnd(clusterEndpoint, invocation)   {}
func (r *roundRobinLoadBalance) typeName() string                        { return LoadBalanceRoundRobin }

type leastActiveLoadBalance struct {
	mu     sync.Mutex
	active map[string]int64
}

func (l *leastActiveLoadBalance) selectIndex(endpoints []clusterEndpoint, inv invocation) int {
	if len(endpoints) == 0 {
		return -1
	}
	if len(endpoints) == 1 {
		return 0
	}
	l.mu.Lock()
	least := int64(-1)
	candidates := make([]clusterEndpoint, 0, len(endpoints))
	candidateIndices := make([]int, 0, len(endpoints))
	for index, endpoint := range endpoints {
		active := l.active[l.activeKey(endpoint, inv)]
		if least < 0 || active < least {
			least = active
			candidates = candidates[:0]
			candidateIndices = candidateIndices[:0]
			candidates = append(candidates, endpoint)
			candidateIndices = append(candidateIndices, index)
		} else if active == least {
			candidates = append(candidates, endpoint)
			candidateIndices = append(candidateIndices, index)
		}
	}
	l.mu.Unlock()
	selected := weightedRandomIndex(candidates)
	if selected < 0 {
		return -1
	}
	return candidateIndices[selected]
}

func (l *leastActiveLoadBalance) onCallStart(endpoint clusterEndpoint, inv invocation) {
	l.mu.Lock()
	l.active[l.activeKey(endpoint, inv)]++
	l.mu.Unlock()
}

func (l *leastActiveLoadBalance) onCallEnd(endpoint clusterEndpoint, inv invocation) {
	key := l.activeKey(endpoint, inv)
	l.mu.Lock()
	if value := l.active[key] - 1; value > 0 {
		l.active[key] = value
	} else {
		delete(l.active, key)
	}
	l.mu.Unlock()
}

func (l *leastActiveLoadBalance) activeKey(endpoint clusterEndpoint, inv invocation) string {
	return inv.serviceKey + "#" + inv.methodName + "#" + endpoint.instance.Address()
}

func (l *leastActiveLoadBalance) typeName() string { return LoadBalanceLeastActive }

type hashRing struct {
	weights map[string]float64
	nodes   map[uint32]registry.InstanceInfo
	keys    []uint32
}

type consistentHashLoadBalance struct {
	mu    sync.Mutex
	rings map[string]*hashRing
}

func (c *consistentHashLoadBalance) selectIndex(endpoints []clusterEndpoint, inv invocation) int {
	if len(endpoints) == 0 {
		return -1
	}
	if len(endpoints) == 1 {
		return 0
	}
	methodKey := inv.serviceKey + "." + inv.methodName
	c.mu.Lock()
	ring := c.rings[methodKey]
	if ring == nil || !ring.matches(endpoints) {
		ring = buildHashRing(endpoints)
		c.rings[methodKey] = ring
	}
	selected := ring.selectAddress(hashKey(inv.hashKey()))
	c.mu.Unlock()
	for i, endpoint := range endpoints {
		if endpoint.instance.Address() == selected {
			return i
		}
	}
	return -1
}

func (c *consistentHashLoadBalance) onCallStart(clusterEndpoint, invocation) {}
func (c *consistentHashLoadBalance) onCallEnd(clusterEndpoint, invocation)   {}
func (c *consistentHashLoadBalance) typeName() string                        { return LoadBalanceConsistentHash }

func buildHashRing(endpoints []clusterEndpoint) *hashRing {
	ring := &hashRing{
		weights: make(map[string]float64, len(endpoints)),
		nodes:   make(map[uint32]registry.InstanceInfo, len(endpoints)*consistentHashReplicas),
	}
	for _, endpoint := range endpoints {
		address := endpoint.instance.Address()
		ring.weights[address] = endpoint.instance.Weight
		for replica := 0; replica < consistentHashReplicas; replica++ {
			hash := hashKey(fmt.Sprintf("%s#%d", address, replica))
			ring.nodes[hash] = endpoint.instance
		}
	}
	ring.keys = make([]uint32, 0, len(ring.nodes))
	for key := range ring.nodes {
		ring.keys = append(ring.keys, key)
	}
	sort.Slice(ring.keys, func(i, j int) bool { return ring.keys[i] < ring.keys[j] })
	return ring
}

func (r *hashRing) matches(endpoints []clusterEndpoint) bool {
	if len(endpoints) != len(r.weights) {
		return false
	}
	for _, endpoint := range endpoints {
		weight, ok := r.weights[endpoint.instance.Address()]
		if !ok || weight != endpoint.instance.Weight {
			return false
		}
	}
	return true
}

func (r *hashRing) selectAddress(key uint32) string {
	if len(r.keys) == 0 {
		return ""
	}
	index := sort.Search(len(r.keys), func(i int) bool { return r.keys[i] >= key })
	if index == len(r.keys) {
		index = 0
	}
	return r.nodes[r.keys[index]].Address()
}

// hashKey mirrors the Java consistent-hash selector: MD5 over UTF-8, then the
// first four digest bytes interpreted as a little-endian unsigned integer.
func hashKey(value string) uint32 {
	digest := md5.Sum([]byte(value))
	return binary.LittleEndian.Uint32(digest[:4])
}
