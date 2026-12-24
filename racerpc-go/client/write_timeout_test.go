package client

import (
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"google.golang.org/protobuf/proto"
)

// zero-value Client 没有配置写超时；Dial 之后必须是默认 10s，且允许显式关闭。
func TestClientWriteTimeoutDefaults(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err := DialWithConfig(ln.Addr().String(), Config{DisableHeartbeat: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if got := c.writeTimeout(); got != defaultWriteTimeout {
		t.Fatalf("default write timeout = %v, want %v", got, defaultWriteTimeout)
	}
	c.SetWriteTimeout(-time.Second)
	if got := c.writeTimeout(); got != 0 {
		t.Fatalf("negative timeout should disable, got %v", got)
	}
	c.SetWriteTimeout(250 * time.Millisecond)
	if got := c.writeTimeout(); got != 250*time.Millisecond {
		t.Fatalf("write timeout = %v, want 250ms", got)
	}
}

// 对端不读时单帧写必须按超时失败，并且连接被关闭（半帧不能继续复用）。
func TestWriteFrameBoundedTimesOutAndClosesConnection(t *testing.T) {
	c := &Client{}
	c.SetWriteTimeout(80 * time.Millisecond)
	clientConn, peerConn := net.Pipe()
	defer peerConn.Close()

	f := frame.Heartbeat(frame.FrameRequest, 1)
	f.Body = make([]byte, 1024)
	start := time.Now()
	err := c.writeFrameBounded(clientConn, f, c.writeTimeout())
	if err == nil {
		t.Fatal("expected write timeout")
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("expected timeout error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("write timeout took %v", elapsed)
	}
	if _, readErr := clientConn.Read(make([]byte, 1)); readErr == nil {
		t.Fatal("connection must be closed after a timed out frame write")
	}
}

// 服务端停读时，unary 调用要在写超时后返回 NETWORK，而不是永远挂住。
func TestCallWriteTimeoutReturnsNetworkError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var peers []net.Conn
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			peers = append(peers, conn)
			mu.Unlock()
			// 故意不读：模拟卡住的服务端。
		}
	}()
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		for _, peer := range peers {
			peer.Close()
		}
	}()

	c, err := DialWithConfig(ln.Addr().String(),
		Config{DisableHeartbeat: true, DisableAutoReconnect: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetWriteTimeout(150 * time.Millisecond)

	big := &pb.EchoReq{Message: strings.Repeat("x", 8<<20)}
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		done <- c.Call("svc", "big", []proto.Message{big}, nil)
	}()

	select {
	case err := <-done:
		rpcErr, ok := err.(*RpcError)
		if !ok || rpcErr.Code != "NETWORK" {
			t.Fatalf("expected NETWORK, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("write timeout did not bound the call")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("call returned after %v", elapsed)
	}
	if c.IsReconnecting() {
		t.Fatal("auto reconnect is disabled, client must not reconnect")
	}
}

// 客户端流式 send 走同一套写超时。
func TestBidiSendWriteTimeout(t *testing.T) {
	c := &Client{}
	c.SetWriteTimeout(80 * time.Millisecond)
	clientConn, peerConn := net.Pipe()
	defer peerConn.Close()
	bs := &BidiStream{
		client:    c,
		conn:      clientConn,
		state:     &streamState{},
		streamID:  1,
		requestID: 1,
	}

	start := time.Now()
	err := bs.Send(&pb.EchoReq{Message: strings.Repeat("x", 4096)})
	if err == nil {
		t.Fatal("expected write timeout on stream send")
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("expected timeout error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("stream send timeout took %v", elapsed)
	}
}
