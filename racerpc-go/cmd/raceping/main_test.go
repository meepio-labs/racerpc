package main

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
)

func TestProbeNativeProvider(t *testing.T) {
	provider := server.New("127.0.0.1:0")
	if err := provider.Start(); err != nil {
		t.Fatal(err)
	}
	defer provider.Stop()
	if _, err := probe(provider.Addr(), time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestProbeRequiresMatchingPong(t *testing.T) {
	for _, scenario := range []string{"wrong-id", "silent"} {
		t.Run(scenario, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			done := make(chan error, 1)
			go func() {
				_, err := probe(listener.Addr().String(), 300*time.Millisecond)
				done <- err
			}()
			peer, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			header := make([]byte, frame.HeaderLength)
			peer.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := io.ReadFull(peer, header); err != nil {
				t.Fatal(err)
			}
			if scenario == "wrong-id" {
				header[5] = byte(frame.FrameHeartbeatPong)
				header[21] ^= 1
				if _, err := peer.Write(header); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("probe accepted an unresponsive peer")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("probe exceeded deadline")
			}
		})
	}
}
