package client

import (
	"errors"
	"io"
	"strconv"
	"testing"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

const bidiServiceKey = "default/demo.EchoService:1.0.0"

// bidi echo：server 把收到的每条消息 echo 回 client。
type bidiEchoHandler struct{}

func (b *bidiEchoHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (b *bidiEchoHandler) Handle(recv *server.BidiReceiver, sender *server.StreamSender) error {
	for {
		msg, err := recv.Recv()
		if err != nil {
			// EOF = client CloseSend，结束
			break
		}
		req, ok := msg.(*pb.EchoReq)
		if !ok {
			return errors.New("unexpected msg type")
		}
		if err := sender.Send(&pb.EchoResp{Message: req.GetMessage(), From: "bidi-echo"}); err != nil {
			return err
		}
	}
	return sender.Close()
}

// 验证 bidi-streaming：client 发 3 条，server echo 回 3 条。
func TestGoBidiSelfLoop(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.RegisterBidiStream(bidiServiceKey, "bidiEcho", &bidiEchoHandler{})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	c, err := Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	bs, err := c.InvokeBidiStream(bidiServiceKey, "bidiEcho", nil,
		func() proto.Message { return &pb.EchoResp{} }, 5000)
	if err != nil {
		t.Fatalf("invoke bidi: %v", err)
	}

	msgs := []string{"m1", "m2", "m3"}
	for _, m := range msgs {
		if err := bs.Send(&pb.EchoReq{Message: m}); err != nil {
			t.Fatalf("send %s: %v", m, err)
		}
		// 同步收一条回响
		resp, rerr := bs.Recv()
		if rerr != nil {
			t.Fatalf("recv after send %s: %v", m, rerr)
		}
		echo := resp.(*pb.EchoResp)
		if echo.GetMessage() != m || echo.GetFrom() != "bidi-echo" {
			t.Fatalf("unexpected echo: %v", echo)
		}
	}
	if err := bs.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
	// 收 EOF
	_, err = bs.Recv()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("want EOF after close send, got %v", err)
	}
}

// 验证 client-streaming：client 发 3 条后 CloseSend，server 汇总回单条响应。
type clientStreamSumHandler struct{}

func (h *clientStreamSumHandler) NewClientMessage() proto.Message { return &pb.EchoReq{} }

func (h *clientStreamSumHandler) Handle(recv *server.BidiReceiver, sender *server.StreamSender) error {
	var count int
	for {
		_, err := recv.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		count++
	}
	if err := sender.Send(&pb.EchoResp{Message: strconv.Itoa(count), From: "client-stream-sum"}); err != nil {
		return err
	}
	return sender.Close()
}

func TestGoClientStreamSelfLoop(t *testing.T) {
	srv := server.New("127.0.0.1:0")
	srv.RegisterBidiStream(bidiServiceKey, "sum", &clientStreamSumHandler{})
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Stop()

	c, err := Dial(srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	bs, err := c.InvokeBidiStream(bidiServiceKey, "sum", nil,
		func() proto.Message { return &pb.EchoResp{} }, 5000)
	if err != nil {
		t.Fatalf("invoke: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := bs.Send(&pb.EchoReq{Message: "x"}); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	if err := bs.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
	// Wait for both DATA and CLOSE before the first read.
	select {
	case <-bs.state.done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the server to finish")
	}
	resp, err := bs.Recv()
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	echo := resp.(*pb.EchoResp)
	if echo.GetMessage() != "3" || echo.GetFrom() != "client-stream-sum" {
		t.Fatalf("unexpected aggregate response: %v", echo)
	}
	// 再收应 EOF
	_, err = bs.Recv()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("want EOF after single response, got %v", err)
	}
}
