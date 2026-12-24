package client

import (
	"net"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// 滚动升级：服务端先发一帧当前版本不认识的类型，客户端应跳过它，
// 同一连接上的后续响应仍能正常匹配。
func TestUnknownFrameTypeIsSkippedOnClient(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err := Dial(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	peer, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	var resp pb.EchoResp
	callErr := make(chan error, 1)
	go func() {
		callErr <- c.Call("default/demo.EchoService:1.0.0", "echo",
			[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp)
	}()

	req := readTestFrame(t, peer)
	unknown, err := frame.Encode(&frame.Frame{FrameType: frame.FrameType(99), RequestID: 5})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(unknown); err != nil {
		t.Fatal(err)
	}
	body, err := wire.BuildResponse(&pb.EchoResp{Message: "ok", From: "peer"})
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(peer, &frame.Frame{
		FrameType: frame.FrameResponse, RequestID: req.RequestID, Body: body,
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-callErr:
		if err != nil {
			t.Fatalf("call after unknown frame failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("call timed out: unknown frame broke the connection")
	}
	if resp.GetMessage() != "ok" || resp.GetFrom() != "peer" {
		t.Fatalf("unexpected response: %+v", &resp)
	}
}
