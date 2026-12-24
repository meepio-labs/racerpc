package server

import (
	"context"
	"testing"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
)

// handler 正常返回时框架补发 STREAM_CLOSE，客户端不会因为忘记显式 Close 而一直等待。
func TestServerStreamAutoClosesOnHandlerReturn(t *testing.T) {
	srv := New("127.0.0.1:0")
	srv.RegisterStream(inflightServiceKey, "stream", streamHandlerFunc(
		func(paramTypes []string, paramBytes [][]byte, sender *StreamSender) error {
			return sender.Send(&pb.EchoResp{Message: "auto-close"})
		}))
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Shutdown(context.Background())

	c, err := client.Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	h := &recordingStreamHandler{}
	if err := invokeGatedStream(c, h); err != nil {
		t.Fatalf("invoke stream: %v", err)
	}
	if h.err != nil {
		t.Fatalf("stream handler error: %v", h.err)
	}
}
