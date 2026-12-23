package client

import (
	"testing"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/registry"
	"google.golang.org/protobuf/proto"
)

func TestWeightedRandomSkipsZeroWeight(t *testing.T) {
	endpoints := []clusterEndpoint{
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 1, Weight: 0}},
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 2, Weight: 1}},
	}
	balancer := newLoadBalancer(LoadBalanceRandom, nil)
	for i := 0; i < 200; i++ {
		if index := balancer.selectIndex(endpoints, invocation{}); index != 1 {
			t.Fatalf("zero-weight instance selected at iteration %d: %d", i, index)
		}
	}
}

func TestWeightedRandomApproximatesWeights(t *testing.T) {
	endpoints := []clusterEndpoint{
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 1, Weight: 1}},
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 2, Weight: 3}},
	}
	balancer := newLoadBalancer(LoadBalanceRandom, nil)
	first := 0
	const samples = 4000
	for i := 0; i < samples; i++ {
		if balancer.selectIndex(endpoints, invocation{}) == 0 {
			first++
		}
	}
	ratio := float64(first) / samples
	if ratio < 0.20 || ratio > 0.30 {
		t.Fatalf("weight-1 share out of range: %.3f", ratio)
	}
}

func TestLeastActivePrefersIdleInstance(t *testing.T) {
	endpoints := []clusterEndpoint{
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 1, Weight: 1}},
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 2, Weight: 1}},
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 3, Weight: 1}},
	}
	balancer := newLoadBalancer(LoadBalanceLeastActive, nil)
	inv := invocation{serviceKey: "svc", methodName: "query"}
	balancer.onCallStart(endpoints[0], inv)
	balancer.onCallStart(endpoints[0], inv)
	balancer.onCallStart(endpoints[1], inv)
	if index := balancer.selectIndex(endpoints, inv); index != 2 {
		t.Fatalf("expected idle instance 2, got %d", index)
	}
	balancer.onCallEnd(endpoints[0], inv)
	balancer.onCallEnd(endpoints[0], inv)
	balancer.onCallEnd(endpoints[1], inv)
	if index := balancer.selectIndex(endpoints, inv); index < 0 {
		t.Fatalf("expected a selection after counters drained, got %d", index)
	}
}

func TestConsistentHashStableAcrossOrderAndReplicaCount(t *testing.T) {
	endpoints := []clusterEndpoint{
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 1, Weight: 1}},
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 2, Weight: 1}},
		{instance: registry.InstanceInfo{Host: "127.0.0.1", Port: 3, Weight: 1}},
	}
	balancer := newLoadBalancer(LoadBalanceConsistentHash, nil)
	inv := invocation{
		serviceKey: "svc",
		methodName: "query",
		args:       []proto.Message{&pb.EchoReq{Message: "tenant-42"}},
	}
	first := balancer.selectIndex(endpoints, inv)
	for i := 0; i < 20; i++ {
		if got := balancer.selectIndex(endpoints, inv); got != first {
			t.Fatalf("same invocation moved from %d to %d", first, got)
		}
	}
	reversed := []clusterEndpoint{endpoints[2], endpoints[1], endpoints[0]}
	if got := balancer.selectIndex(reversed, inv); got != 2-first {
		t.Fatalf("selection changed after instance order changed: first=%d reversed=%d", first, got)
	}
}
