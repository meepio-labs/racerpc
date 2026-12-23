package client

import (
	"net"
	"testing"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// Go SDK 自闭环：Go server + Go client，证明 frame/wire/client/server 链路通。
// M3 会扩展为 Java↔Go 跨语言。
func TestGoUnarySelfLoop(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.Register("default/demo.EchoService:1.0.0", "echo", func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
		var req pb.EchoReq
		if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
			return nil, err
		}
		return &pb.EchoResp{Message: req.GetMessage(), From: "go-server"}, nil
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Stop()

	addr := srv.Addr()
	_, port, _ := net.SplitHostPort(addr)

	cli, err := Dial("127.0.0.1:" + port)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	var resp pb.EchoResp
	if err := cli.Call("default/demo.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: "hi-go"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	if resp.GetMessage() != "hi-go" || resp.GetFrom() != "go-server" {
		t.Fatalf("unexpected resp: %+v", &resp)
	}
}

