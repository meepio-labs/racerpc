package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/errcode"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"google.golang.org/protobuf/proto"
)

const authServiceKey = "default/demo.AuthService:1.0.0"

// newAuthServer 启动一个带静态 token 认证的服务端；handlerCalls 用于断言被拒绝的请求没进业务。
func newAuthServer(t *testing.T, policy AccessPolicy) (*Server, *int) {
	t.Helper()
	srv := New("127.0.0.1:0")
	handlerCalls := 0
	srv.Register(authServiceKey, "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			handlerCalls++
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage()}, nil
		})
	srv.SetAuthenticator(StaticTokenAuthenticator(map[string]string{"token-a": "alice"}))
	srv.SetAccessPolicy(policy)
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	return srv, &handlerCalls
}

func dialAuthClient(t *testing.T, srv *Server, metadata map[string]string) *client.Client {
	t.Helper()
	c, err := client.DialWithConfig(srv.Addr(), client.Config{Metadata: metadata})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func callEcho(t *testing.T, c *client.Client) error {
	t.Helper()
	var resp pb.EchoResp
	return c.Call(authServiceKey, "echo", []proto.Message{&pb.EchoReq{Message: "hello"}}, &resp)
}

func TestAuthRejectsMissingToken(t *testing.T) {
	srv, handlerCalls := newAuthServer(t, nil)
	c := dialAuthClient(t, srv, nil)

	err := callEcho(t, c)
	var rpcErr *client.RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != errcode.UNAUTHORIZED {
		t.Fatalf("err = %v, want UNAUTHORIZED", err)
	}
	if *handlerCalls != 0 {
		t.Fatalf("handler ran %d times for rejected request", *handlerCalls)
	}
}

func TestAuthRejectsInvalidToken(t *testing.T) {
	srv, _ := newAuthServer(t, nil)
	c := dialAuthClient(t, srv, map[string]string{"authToken": "bad-token"})

	err := callEcho(t, c)
	var rpcErr *client.RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != errcode.UNAUTHORIZED {
		t.Fatalf("err = %v, want UNAUTHORIZED", err)
	}
}

func TestAuthForbidsMethodOutsidePolicy(t *testing.T) {
	srv, handlerCalls := newAuthServer(t, func(principal string, req AuthRequest) bool {
		return principal == "alice" && req.ServiceKey != authServiceKey
	})
	c := dialAuthClient(t, srv, map[string]string{"authToken": "token-a"})

	err := callEcho(t, c)
	var rpcErr *client.RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != errcode.FORBIDDEN {
		t.Fatalf("err = %v, want FORBIDDEN", err)
	}
	if *handlerCalls != 0 {
		t.Fatalf("handler ran %d times for forbidden request", *handlerCalls)
	}
}

// 客户端 metadata 不允许覆盖框架写入的 serviceKey/methodName 路由键。
func TestAuthAllowsCallAndProtectsRouteKeys(t *testing.T) {
	srv, handlerCalls := newAuthServer(t, func(principal string, req AuthRequest) bool {
		return principal == "alice" && req.Caller == "app-a" && req.ServiceKey == authServiceKey
	})
	c := dialAuthClient(t, srv, map[string]string{
		"authToken":  "token-a",
		"caller":     "app-a",
		"serviceKey": "spoofed/other.Service:9.9.9",
	})

	var resp pb.EchoResp
	if err := c.Call(authServiceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: "hi"}}, &resp); err != nil {
		t.Fatalf("call: %v", err)
	}
	if resp.GetMessage() != "hi" {
		t.Fatalf("message = %q", resp.GetMessage())
	}
	if *handlerCalls != 1 {
		t.Fatalf("handler calls = %d, want 1", *handlerCalls)
	}

	// SetMetadata 整体替换，生效于后续调用。
	c.SetMetadata(map[string]string{"authToken": "token-a"})
	if got := c.Metadata()["caller"]; got != "" {
		t.Fatalf("metadata not replaced: caller=%q", got)
	}
}

// 流式入口同样在进入 handler 前认证，失败回 STREAM_RST 且不推送任何数据。
func TestAuthRejectsStreamOpen(t *testing.T) {
	srv, _ := newAuthServer(t, nil)
	srv.RegisterStream(authServiceKey, "stream",
		streamHandlerFunc(func(_ []string, _ [][]byte, sender *StreamSender) error {
			t.Error("stream handler must not run before authentication")
			return sender.Close()
		}))

	conn := dialTestConn(t, srv.Addr())
	defer conn.Close()

	req := &frame.Frame{
		FrameType:        frame.FrameStreamOpen,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         21,
		RequestID:        22,
		Body:             []byte{},
	}
	encoded, err := frame.Encode(req)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, err := conn.Write(encoded); err != nil {
		t.Fatalf("write: %v", err)
	}

	resp, err := readTestFrame(conn)
	if err != nil {
		t.Fatalf("read rst: %v", err)
	}
	if resp.FrameType != frame.FrameStreamRst {
		t.Fatalf("frame type = %d, want STREAM_RST", resp.FrameType)
	}
	if errText := resp.Attachments["error"]; !strings.Contains(errText, errcode.UNAUTHORIZED) {
		t.Fatalf("rst error = %q, want UNAUTHORIZED", errText)
	}
}
