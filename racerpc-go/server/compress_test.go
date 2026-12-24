package server

import (
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
)

func TestServerRejectsUnsupportedCompressionBeforeListen(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetCompression(frame.CompressSnappy, 0)

	err := srv.Start()
	if err == nil {
		t.Fatal("SNAPPY compression must be rejected before listening")
	}
	if !strings.Contains(err.Error(), "compressType") {
		t.Fatalf("unexpected error: %v", err)
	}
	if srv.ln != nil {
		t.Fatal("server must not start listening with invalid compression")
	}
}

func TestStreamSenderAppliesConfiguredCompression(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.SetCompression(frame.CompressGzip, 0)
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	sender := srv.newStreamSender(serverConn, nil, &frame.Frame{
		StreamID:         7,
		RequestID:        9,
		ConsistencyLevel: frame.ConsistencyAP,
	})
	sent := make(chan error, 1)
	go func() {
		sent <- sender.Send(&pb.EchoResp{
			Message: strings.Repeat("stream-data-", 128),
			From:    "compress",
		})
	}()

	_ = clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	header := make([]byte, frame.HeaderLength)
	if _, err := io.ReadFull(clientConn, header); err != nil {
		t.Fatalf("read header: %v", err)
	}
	bodyLength := int(binary.BigEndian.Uint32(header[26:30]))
	attachLength := int(binary.BigEndian.Uint32(header[30:34]))
	payload := make([]byte, bodyLength+attachLength)
	if _, err := io.ReadFull(clientConn, payload); err != nil {
		t.Fatalf("read payload: %v", err)
	}
	if err := <-sent; err != nil {
		t.Fatalf("send stream frame: %v", err)
	}

	decoded, consumed, err := frame.Decode(append(header, payload...))
	if err != nil {
		t.Fatalf("decode stream frame: %v", err)
	}
	if consumed != frame.HeaderLength+bodyLength+attachLength {
		t.Fatalf("consumed %d bytes", consumed)
	}
	if decoded.CompressType != frame.CompressGzip {
		t.Fatalf("stream frame compressType = %d, want GZIP", decoded.CompressType)
	}
	if !strings.Contains(string(decoded.Body), "stream-data-") {
		t.Fatalf("unexpected decoded stream body: %q", decoded.Body)
	}
}
