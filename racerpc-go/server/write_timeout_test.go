package server

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
)

// 对端完全不读时，写操作必须在写超时后失败，并由 connState 关闭连接，
// 避免慢客户端永久占住写锁和 handler 协程。
func TestWriteTimeoutClosesStalledConnection(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	cs := &connState{writeTimeout: 50 * time.Millisecond}
	f := &frame.Frame{FrameType: frame.FrameStreamData, StreamID: 1, RequestID: 1, Body: []byte("payload")}

	start := time.Now()
	err := writeConn(server, cs, f, frame.CompressNone, 0)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("write to stalled peer should fail after write timeout")
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) && !isTimeoutError(err) {
		t.Fatalf("expected deadline error, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("write took %s, write timeout was not applied", elapsed)
	}
	if _, writeErr := server.Write([]byte("x")); writeErr == nil {
		t.Fatal("connection should be closed after a failed write")
	}
}

func isTimeoutError(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

// SetWriteTimeout 在连接准入时复制到 connState，<=0 表示不限。
func TestWriteTimeoutCopiedOnReserve(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetWriteTimeout(0)
	server, client := net.Pipe()
	defer client.Close()
	defer server.Close()

	cs, admitted := srv.reserveConn(server)
	if !admitted {
		t.Fatal("connection should be admitted")
	}
	if cs.writeTimeout != 0 {
		t.Fatalf("write timeout = %s, want disabled", cs.writeTimeout)
	}
}

// 默认值与其他三端对齐：单帧写 10s。
func TestDefaultWriteTimeout(t *testing.T) {
	srv := New("127.0.0.1:0")
	server, client := net.Pipe()
	defer client.Close()
	defer server.Close()

	cs, admitted := srv.reserveConn(server)
	if !admitted {
		t.Fatal("connection should be admitted")
	}
	if cs.writeTimeout != defaultWriteTimeout {
		t.Fatalf("write timeout = %s, want %s", cs.writeTimeout, defaultWriteTimeout)
	}
}
