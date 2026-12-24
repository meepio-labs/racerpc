// Package racetrace 定义跨语言一致的链路追踪钩子。
//
// 框架只在调用边界回调 StartSpan/End，不引入任何 APM 依赖。接入 SkyWalking、
// OpenTelemetry 或自研埋点时，实现 Tracer 与 Span 两个接口即可。
//
// traceId/spanId 经 RACE attachments 的 traceId/spanId 键透传，与 Java、Python、
// Node 三个 SDK 完全一致，因此任意语言之间的调用链可以互相串联。
package racetrace

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"
)

// Span 是一次调用的追踪片段。End 只会被调用一次，err 为 nil 表示成功。
type Span interface {
	// End 结束片段。err 非空时实现方应把失败信息记录到 span 上。
	End(err error)
}

// Tagger 是可选的 Span 扩展。希望接收框架语义标签（stream、streamRole、
// streamDataFrames 等）的实现方同时实现 Tag 即可。框架用类型断言探测，
// 未实现时标签静默丢弃，因此既有 Tracer 实现无需改动。
type Tagger interface {
	Tag(key, value string)
}

// Tag 向 span 写入一个语义标签。span 为 nil、实现方未实现 Tagger、
// 或 Tag 自身 panic 时一律忽略：追踪实现的问题不能影响 RPC。
func Tag(span Span, key, value string) {
	tagger, ok := span.(Tagger)
	if !ok {
		return
	}
	defer func() { _ = recover() }()
	tagger.Tag(key, value)
}

// End 结束 span，并吞掉实现方在 End 里抛出的 panic，避免把已完成的调用
// 变成连接级故障。
func End(span Span, err error) {
	if span == nil {
		return
	}
	defer func() { _ = recover() }()
	span.End(err)
}

// RejectedError 表示请求在进入业务处理器之前被框架拒绝：认证失败、限流、
// 协议错误、方法不存在等。Tracer 实现可以据此把 span 标记成拒绝而不是业务失败。
type RejectedError struct {
	Code    string
	Message string
}

func (e *RejectedError) Error() string {
	return "rpc request rejected: " + e.Code + ": " + e.Message
}

// Tracer 创建 Span。StartSpan 在调用线程同步执行，实现里不要做阻塞 IO，
// 否则会直接进入 RPC 的关键路径。
//
// name 形如 serviceKey#methodName，traceID 一定非空，spanID 是本跳的片段标识。
type Tracer interface {
	StartSpan(name, traceID, spanID string) Span
}

// spanSeq 为随机源不可用时的兜底计数，保证 ID 仍然唯一。
var spanSeq atomic.Uint64

// NewTraceID 生成 32 位十六进制 traceId。
func NewTraceID() string {
	return randomHex(16)
}

// NewSpanID 生成 16 位十六进制 spanId。
func NewSpanID() string {
	return randomHex(8)
}

// randomHex 返回 n 字节的随机十六进制串；crypto/rand 失败时退回时间戳+计数，
// 保证调用链不会因为拿不到随机数而断掉。
func randomHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err == nil {
		return hex.EncodeToString(buf)
	}
	seq := spanSeq.Add(1)
	return fmt.Sprintf("%016x%08x", uint64(time.Now().UnixNano()), seq)[:n*2]
}
