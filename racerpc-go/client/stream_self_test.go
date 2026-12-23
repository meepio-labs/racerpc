package client

import (
	"net"
	"testing"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

// Go streaming 自闭环：Go server stream + Go client stream，证明 STREAM_OPEN/DATA/CLOSE 链路通。
func TestGoStreamSelfLoop(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.RegisterStream("default/demo.EchoService:1.0.0", "stream",
		&streamEchoHandler{})
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Stop()

	_, port, _ := net.SplitHostPort(srv.Addr())
	cli, err := Dial("127.0.0.1:" + port)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()

	var got []string
	h := &collectHandler{onData: func(seq int, m proto.Message) {
		got = append(got, m.(*pb.EchoResp).GetMessage())
	}}
	err = cli.InvokeStream("default/demo.EchoService:1.0.0", "stream",
		[]proto.Message{&pb.EchoReq{Message: "s"}}, func() proto.Message { return &pb.EchoResp{} }, h, 3000)
	if err != nil {
		t.Fatalf("invoke stream: %v", err)
	}
	if !h.completed {
		t.Fatal("stream not completed")
	}
	if len(got) != 3 || got[0] != "s-1" || got[1] != "s-2" || got[2] != "s-3" {
		t.Fatalf("unexpected stream data: %v", got)
	}
}

type streamEchoHandler struct{}

func (h *streamEchoHandler) Handle(paramTypes []string, paramBytes [][]byte, sender *server.StreamSender) error {
	var req pb.EchoReq
	proto.Unmarshal(paramBytes[0], &req)
	for i := 1; i <= 3; i++ {
		sender.Send(&pb.EchoResp{Message: req.GetMessage() + "-" + itoa(i), From: "go-stream"})
	}
	return sender.Close()
}

func itoa(i int) string {
	if i == 1 {
		return "1"
	}
	if i == 2 {
		return "2"
	}
	return "3"
}

type collectHandler struct {
	onData    func(seq int, m proto.Message)
	completed bool
	err       error
}

func (h *collectHandler) OnData(seq int, m proto.Message) { h.onData(seq, m) }
func (h *collectHandler) OnComplete()                     { h.completed = true }
func (h *collectHandler) OnError(err error)               { h.err = err }
