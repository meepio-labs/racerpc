// Command benchmark 是 Go 侧进程内 unary 压测工具。
//
// 进程内起 server + N 并发 client，跑固定时长或固定请求数，输出 QPS / p50 / p99 / err%。
// 仅作回归基线与跨语言横向对比用，非生产级压测（无预热分层、无火焰图）。
//
// 用法：
//
//	benchmark -duration=5s -concurrency=64 -message=hi
//	benchmark -requests=100000 -concurrency=32
//
// 输出（单行 JSON，便于聚合）：
//
//	{"lang":"go","concurrency":64,"requests":312000,"duration_s":5.0,
//	 "qps":62400,"p50_us":120,"p99_us":380,"err":0}
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/meepio-labs/racerpc/racerpc-go/demo"
	"github.com/meepio-labs/racerpc/racerpc-go/client"
	"github.com/meepio-labs/racerpc/racerpc-go/server"
	"google.golang.org/protobuf/proto"
)

const serviceKey = "default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0"

func main() {
	duration := flag.Duration("duration", 5*time.Second, "压测时长；与 -requests 互斥，非 0 时按时长跑")
	requests := flag.Int("requests", 0, "总请求数；非 0 时按数量跑，忽略 -duration")
	concurrency := flag.Int("concurrency", 64, "并发 worker 数")
	msg := flag.String("message", "hi", "echo 负载内容")
	flag.Parse()

	srv := server.New("127.0.0.1:0")
	srv.Register(serviceKey, "echo",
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
	defer srv.Stop()

	cli, err := client.Dial(srv.Addr())
	if err != nil {
		fmt.Fprintln(os.Stderr, "dial failed:", err)
		os.Exit(1)
	}
	defer cli.Close()

	// 预热 200 次，排除 JIT/连接建链抖动
	for i := 0; i < 200; i++ {
		var resp pb.EchoResp
		if err := cli.Call(serviceKey, "echo",
			[]proto.Message{&pb.EchoReq{Message: *msg}}, &resp); err != nil {
			fmt.Fprintln(os.Stderr, "warmup err:", err)
			os.Exit(1)
		}
	}

	var latencies []int64 // ns
	var latMu sync.Mutex
	var total int64
	var errs int64

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(*concurrency)

	if *requests > 0 {
		// 按总请求数跑
		var remaining int64 = int64(*requests)
		for w := 0; w < *concurrency; w++ {
			go func() {
				defer wg.Done()
				for {
					n := atomic.AddInt64(&remaining, -1)
					if n < 0 {
						return
					}
					invoke(cli, *msg, &latencies, &latMu, &total, &errs)
				}
			}()
		}
		wg.Wait()
	} else {
		// 按时长跑
		go func() {
			time.Sleep(*duration)
			close(stop)
		}()
		for w := 0; w < *concurrency; w++ {
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					invoke(cli, *msg, &latencies, &latMu, &total, &errs)
				}
			}()
		}
		wg.Wait()
	}

	latMu.Lock()
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := pct(latencies, 50)
	p99 := pct(latencies, 99)
	latMu.Unlock()

	var elapsedS float64
	if *requests > 0 {
		elapsedS = -1 // 按数量模式不报时长
	} else {
		elapsedS = duration.Seconds()
	}
	qps := float64(0)
	if elapsedS > 0 {
		qps = float64(total) / elapsedS
	}
	fmt.Printf("{\"lang\":\"go\",\"concurrency\":%d,\"requests\":%d,\"duration_s\":%.2f,"+
		"\"qps\":%.0f,\"p50_us\":%d,\"p99_us\":%d,\"err\":%d,\"goroutines\":%d}\n",
		*concurrency, total, elapsedS, qps, p50/1000, p99/1000, errs, runtime.NumGoroutine())
}

func invoke(cli *client.Client, msg string, latencies *[]int64, latMu *sync.Mutex,
	total, errs *int64) {
	start := time.Now()
	var resp pb.EchoResp
	err := cli.Call(serviceKey, "echo",
		[]proto.Message{&pb.EchoReq{Message: msg}}, &resp)
	d := time.Since(start).Nanoseconds()
	latMu.Lock()
	*latencies = append(*latencies, d)
	*total++
	latMu.Unlock()
	if err != nil {
		atomic.AddInt64(errs, 1)
	}
}

func pct(sorted []int64, p int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := (len(sorted) * p) / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
