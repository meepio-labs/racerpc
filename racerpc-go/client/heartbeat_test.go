package client

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
)

func readTestFrame(t *testing.T, conn net.Conn) *frame.Frame {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	header := make([]byte, frame.HeaderLength)
	if _, err := io.ReadFull(conn, header); err != nil {
		t.Fatal(err)
	}
	size := binary.BigEndian.Uint32(header[26:]) + binary.BigEndian.Uint32(header[30:])
	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatal(err)
	}
	f, _, err := frame.Decode(append(header, payload...))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestHeartbeatRoundTripAndStalePong(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err := DialWithConfig(ln.Addr().String(), Config{HeartbeatInterval: 50 * time.Millisecond, HeartbeatTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	peer, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	first := readTestFrame(t, peer)
	if first.FrameType != frame.FrameHeartbeatPing {
		t.Fatalf("expected PING, got %v", first)
	}
	if err := writeFrame(peer, frame.Heartbeat(frame.FrameHeartbeatPong, first.RequestID)); err != nil {
		t.Fatal(err)
	}
	next := readTestFrame(t, peer)
	if next.FrameType != frame.FrameHeartbeatPing || next.RequestID == first.RequestID {
		t.Fatal("expected new probe")
	}

	done := make(chan error, 1)
	go func() { done <- c.Call("svc", "slow", nil, nil) }()
	req := readTestFrame(t, peer)
	if req.FrameType != frame.FrameRequest {
		t.Fatalf("expected request, got %v", req)
	}
	if err := writeFrame(peer, frame.Heartbeat(frame.FrameHeartbeatPong, first.RequestID)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("stale PONG kept pending call alive")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat timeout did not end the call")
	}
}
