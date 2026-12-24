// Command conformance 是 Java↔Go 跨语言互通的 Go 侧驱动程序。
//
// 用法：
//
//	conformance -mode=server -port=18890
//	  启动 Go provider，监听 port，注册 demo.EchoService.echo。
//	  就绪后向 stdout 打印 "READY <port>"，随后阻塞直到收到 SIGTERM/被 kill。
//
//	conformance -mode=client -addr=127.0.0.1:18890 -message=hi
//	  作为 Go consumer 调用对端 provider 的 echo，结果打印 "OK <message>|<from>" 或 "ERR <msg>" 后退出。
//
// Java 端测试用 ProcessBuilder 启动本程序，解析 stdout 协调。
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/meepio-labs/racerpc/racerpc-go/client"
	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

func main() {
	mode := flag.String("mode", "server", "server | client")
	port := flag.String("port", "18890", "server listen port")
	addr := flag.String("addr", "", "client: target addr host:port")
	message := flag.String("message", "hi", "client: echo message")
	stream := flag.Bool("stream", false, "client: invoke server-streaming instead of unary")
	bidi := flag.Bool("bidi", false, "client: invoke bidirectional streaming")
	trace := flag.String("trace", "", "client: send this traceId plus fixed spanId/grayTag/tenantId as attachments")
	compress := flag.String("compress", "none", "server/client: none | gzip")
	flag.Parse()

	switch *mode {
	case "server":
		runServer(*port, *compress)
	case "client":
		if *bidi {
			runBidiClient(*addr, *message, *compress)
		} else if *stream {
			runStreamClient(*addr, *message, *compress)
		} else {
			runClient(*addr, *message, *trace, *compress)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown mode:", *mode)
		os.Exit(2)
	}
}

// dialConformance 按 -compress 选项建立连接，未知取值直接作为参数错误退出。
func dialConformance(addr, compress string) (*client.Client, error) {
	cfg := client.Config{}
	switch compress {
	case "", "none":
	case "gzip":
		cfg.Compress = frame.CompressGzip
	default:
		fmt.Fprintln(os.Stderr, "unknown -compress:", compress)
		os.Exit(2)
	}
	return client.DialWithConfig(addr, cfg)
}

// runBidiClient 调用对端的双向流方法，发送三条消息、半关闭后收集三条响应。
func runBidiClient(addr, message, compress string) {
	if addr == "" {
		fmt.Fprintln(os.Stderr, "client: -addr required")
		os.Exit(2)
	}
	cli, err := dialConformance(addr, compress)
	if err != nil {
		fmt.Println("ERR dial:", err)
		return
	}
	defer cli.Close()
	bs, err := cli.InvokeBidiStream(
		"default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0", "bidi",
		[]proto.Message{&pb.EchoReq{Message: message}},
		func() proto.Message { return &pb.EchoResp{} }, 5000)
	if err != nil {
		fmt.Println("ERR bidi open:", err)
		return
	}
	for i := 1; i <= 3; i++ {
		if err := bs.Send(&pb.EchoReq{Message: fmt.Sprintf("%s-%d", message, i)}); err != nil {
			fmt.Println("ERR bidi send:", err)
			return
		}
	}
	if err := bs.CloseSend(); err != nil {
		fmt.Println("ERR bidi close-send:", err)
		return
	}
	values := make([]string, 0, 3)
	for len(values) < 3 {
		msg, err := bs.Recv()
		if err != nil {
			fmt.Println("ERR bidi recv:", err)
			return
		}
		values = append(values, msg.(*pb.EchoResp).GetMessage())
	}
	if _, err := bs.Recv(); err != io.EOF {
		fmt.Println("ERR bidi close:", err)
		return
	}
	fmt.Printf("OKBIDI %d|%s\n", len(values), strings.Join(values, ","))
}

func runServer(port, compress string) {
	srv := server.New("127.0.0.1:" + port)
	if compress == "gzip" {
		srv.SetCompression(frame.CompressGzip, 0)
	} else if compress != "" && compress != "none" {
		fmt.Fprintln(os.Stderr, "unknown -compress:", compress)
		os.Exit(2)
	}
	srv.Register("default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0", "echo",
		func(paramTypes []string, paramBytes [][]byte) (proto.Message, error) {
			var req pb.EchoReq
			if err := proto.Unmarshal(paramBytes[0], &req); err != nil {
				return nil, err
			}
			return &pb.EchoResp{Message: req.GetMessage(), From: "go-server"}, nil
		})
	if err := srv.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "server start failed:", err)
		os.Exit(1)
	}
	fmt.Println("READY " + srv.Addr())
	os.Stdout.Sync()

	// 阻塞直到收到信号
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	srv.Stop()
}

func runClient(addr, message, trace, compress string) {
	if addr == "" {
		fmt.Fprintln(os.Stderr, "client: -addr required")
		os.Exit(2)
	}
	cli, err := dialConformance(addr, compress)
	if err != nil {
		fmt.Println("ERR dial:", err)
		return
	}
	defer cli.Close()
	ctx := context.Background()
	if trace != "" {
		// 跨语言上下文透传：Provider 端应能在调用上下文里读到这几个值。
		ctx = rpccontext.WithMetadata(ctx, map[string]string{
			rpccontext.TraceIDKey:  trace,
			rpccontext.SpanIDKey:   "cross-span",
			rpccontext.GrayTagKey:  "gray-ci",
			rpccontext.TenantIDKey: "tenant-ci",
			"bizChannel":           "ci-channel",
		})
	}
	var resp pb.EchoResp
	if err := cli.CallCtx(ctx, "default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0", "echo",
		[]proto.Message{&pb.EchoReq{Message: message}}, &resp); err != nil {
		fmt.Println("ERR call:", err)
		return
	}
	fmt.Printf("OK %s|%s\n", resp.GetMessage(), resp.GetFrom())
}

// runStreamClient 调用对端的 server-streaming 方法，收集分片后打印 OKSTREAM <count>|<last>.
func runStreamClient(addr, message, compress string) {
	if addr == "" {
		fmt.Fprintln(os.Stderr, "client: -addr required")
		os.Exit(2)
	}
	cli, err := dialConformance(addr, compress)
	if err != nil {
		fmt.Println("ERR dial:", err)
		return
	}
	defer cli.Close()
	var count int
	var last string
	h := &streamCollector{onData: func(seq int, m proto.Message) {
		count++
		last = m.(*pb.EchoResp).GetMessage()
	}}
	if err := cli.InvokeStream("default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0",
		"stream", []proto.Message{&pb.EchoReq{Message: message}},
		func() proto.Message { return &pb.EchoResp{} }, h, 5000); err != nil {
		fmt.Println("ERR stream:", err)
		return
	}
	if h.err != nil {
		fmt.Println("ERR stream handler:", h.err)
		return
	}
	fmt.Printf("OKSTREAM %d|%s\n", count, last)
}

type streamCollector struct {
	onData    func(seq int, m proto.Message)
	completed bool
	err       error
}

func (h *streamCollector) OnData(seq int, m proto.Message) { h.onData(seq, m) }
func (h *streamCollector) OnComplete()                     { h.completed = true }
func (h *streamCollector) OnError(err error)               { h.err = err }
