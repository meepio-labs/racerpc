package client

import (
	"strings"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

const compressServiceKey = "default/demo.EchoService:1.0.0"

func startCompressServer(t *testing.T, compress frame.CompressType) *server.Server {
	t.Helper()
	srv := server.New("127.0.0.1:0")
	srv.SetCompression(compress, 0)
	srv.Register(compressServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage(), From: "compress"}, nil
		})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return srv
}

// 双向 gzip：请求由客户端压缩、响应由服务端压缩，验证两端策略都接入实际调用链路。
func TestGzipCompressionBothDirections(t *testing.T) {
	srv := startCompressServer(t, frame.CompressGzip)
	cli, err := DialWithConfig(srv.Addr(), Config{
		Compress:           frame.CompressGzip,
		CompressMinBytes:   0,
		DefaultCallTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	message := strings.Repeat("payload-", 512)
	var resp pb.EchoResp
	if err := cli.Call(compressServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: message}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	if resp.GetMessage() != message || resp.GetFrom() != "compress" {
		t.Fatalf("unexpected response: len=%d from=%q", len(resp.GetMessage()), resp.GetFrom())
	}
}

// 客户端不压缩、服务端压缩响应：客户端必须能解开对端的 gzip 正文。
func TestGzipResponseDecodedWhenClientSendsPlain(t *testing.T) {
	srv := startCompressServer(t, frame.CompressGzip)
	cli, err := DialWithConfig(srv.Addr(), Config{DefaultCallTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	message := strings.Repeat("plain-request-", 256)
	var resp pb.EchoResp
	if err := cli.Call(compressServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: message}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	if resp.GetMessage() != message {
		t.Fatalf("response body mismatch")
	}
}

func TestDialRejectsUnsupportedCompression(t *testing.T) {
	_, err := DialWithConfig("127.0.0.1:0", Config{Compress: frame.CompressSnappy})
	if err == nil {
		t.Fatal("SNAPPY compression must be rejected before dialing")
	}
	if !strings.Contains(err.Error(), "compressType") {
		t.Fatalf("unexpected error: %v", err)
	}
}
