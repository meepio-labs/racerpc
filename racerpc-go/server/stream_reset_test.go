package server

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
)

// 业务异常消息超过附件上限时，RST 必须仍然可发送：客户端收到固定短消息而不是一直等流结束。
func TestStreamSenderCapsOversizedResetMessage(t *testing.T) {
	srv := New("127.0.0.1:0")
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
		sent <- sender.Error(errors.New(strings.Repeat("x", frame.MaxAttachLength+1)))
	}()

	decoded := readResetFrame(t, clientConn)
	if err := <-sent; err != nil {
		t.Fatalf("send reset: %v", err)
	}
	if decoded.FrameType != frame.FrameStreamRst {
		t.Fatalf("frameType = %d, want STREAM_RST", decoded.FrameType)
	}
	if got := decoded.Attachments["error"]; got != frame.RstMessageTooLong {
		t.Fatalf("error = %q, want %q", got, frame.RstMessageTooLong)
	}
	if got := decoded.Attachments["errorCode"]; got != "UNKNOWN" {
		t.Fatalf("errorCode = %q, want UNKNOWN", got)
	}
}

func TestStreamResetCodePreservesPrefixedMessage(t *testing.T) {
	code, message := streamResetCode(&streamErr{"LIMIT: server busy"})
	if code != "LIMIT" || message != "LIMIT: server busy" {
		t.Fatalf("code=%q message=%q", code, message)
	}
}

func TestStreamResetCodeMapsTooLargeToSerialize(t *testing.T) {
	code, _ := streamResetCode(&frame.ErrFrameTooLarge{
		Field:  "bodyLength",
		Length: uint32(frame.MaxBodyLength + 1),
		Max:    frame.MaxBodyLength,
	})
	if code != "SERIALIZE" {
		t.Fatalf("code = %q, want SERIALIZE", code)
	}
}

func readResetFrame(t *testing.T, conn net.Conn) *frame.Frame {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	header := make([]byte, frame.HeaderLength)
	if _, err := io.ReadFull(conn, header); err != nil {
		t.Fatalf("read header: %v", err)
	}
	bodyLength := int(binary.BigEndian.Uint32(header[26:30]))
	attachLength := int(binary.BigEndian.Uint32(header[30:34]))
	payload := make([]byte, bodyLength+attachLength)
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatalf("read payload: %v", err)
	}
	decoded, consumed, err := frame.Decode(append(header, payload...))
	if err != nil {
		t.Fatalf("decode reset: %v", err)
	}
	if consumed != frame.HeaderLength+bodyLength+attachLength {
		t.Fatalf("consumed %d bytes", consumed)
	}
	return decoded
}
