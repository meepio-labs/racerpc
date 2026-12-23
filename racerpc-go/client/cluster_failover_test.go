package client

import (
	"context"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/registry"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

func TestClusterFailoverRetriesIdempotentNetworkError(t *testing.T) {
	s1 := startTaggedEchoServer(t, "s1")
	s2 := startTaggedEchoServer(t, "s2")
	reg, cc := startClusterFor(t, s1, s2, ClusterOptions{
		LoadBalance: LoadBalanceRoundRobin,
		Retries:     2,
		Idempotent:  true,
	})
	defer reg.Close()
	defer cc.Close()

	stopTaggedServer(t, s1)
	var out pb.EchoResp
	if err := cc.Call(clusterServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "retry"}}, &out); err != nil {
		t.Fatalf("idempotent failover should succeed: %v", err)
	}
	if out.GetFrom() != "s2" {
		t.Fatalf("expected failover to s2, got %q", out.GetFrom())
	}
}

func TestClusterFailoverDoesNotRetryNonIdempotentCall(t *testing.T) {
	s1 := startTaggedEchoServer(t, "s1")
	s2 := startTaggedEchoServer(t, "s2")
	reg, cc := startClusterFor(t, s1, s2, ClusterOptions{
		LoadBalance: LoadBalanceRoundRobin,
		Retries:     2,
		Idempotent:  false,
	})
	defer reg.Close()
	defer cc.Close()

	stopTaggedServer(t, s1)
	var out pb.EchoResp
	err := cc.Call(clusterServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "once"}}, &out)
	if err == nil {
		t.Fatalf("non-idempotent call must not fail over, got reply from %q", out.GetFrom())
	}
}

// stopTaggedServer 走优雅停机，确保竞态窗口内刚 accept 的连接也会拒绝新请求。
// 仅调用 Stop + DisconnectAll 时，acceptLoop 已接受但尚未登记到 conns 的连接
// 可能逃过 DisconnectAll，导致测试偶发拿到成功响应。
func stopTaggedServer(t *testing.T, srv *server.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !srv.Shutdown(ctx) {
		t.Fatal("server did not drain before shutdown timeout")
	}
	srv.DisconnectAll()
}

func startTaggedEchoServer(t *testing.T, tag string) *server.Server {
	t.Helper()
	srv := server.New("127.0.0.1:0")
	srv.Register(clusterServiceKey, "echo", func(_ []string, _ [][]byte) (proto.Message, error) {
		return &pb.EchoResp{From: tag}, nil
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("start %s: %v", tag, err)
	}
	t.Cleanup(srv.Stop)
	return srv
}

func startClusterFor(t *testing.T, s1, s2 *server.Server, options ClusterOptions) (*registry.StaticRegistry, *ClusterClient) {
	t.Helper()
	reg := registry.NewStaticRegistry()
	cc := NewClusterClientWithOptions(reg, Config{
		AutoReconnect:      true,
		ReconnectInitial:   10 * time.Millisecond,
		ReconnectMax:       50 * time.Millisecond,
		DefaultCallTimeout: 2 * time.Second,
	}, options)
	if err := cc.Subscribe(clusterServiceKey); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for _, srv := range []*server.Server{s1, s2} {
		if err := reg.Register(registry.InstanceInfo{
			ServiceKey: clusterServiceKey,
			Host:       "127.0.0.1",
			Port:       portOf(srv.Addr()),
		}, registry.DefaultRegisterOptions()); err != nil {
			t.Fatalf("register: %v", err)
		}
	}
	return reg, cc
}
