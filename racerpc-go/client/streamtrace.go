package client

import (
	"context"
	"strconv"
	"sync/atomic"

	"github.com/meepio-labs/racerpc/racerpc-go/racetrace"
)

// streamTrace 一条流会话的 Span 生命周期。STREAM_OPEN 时创建，收到
// STREAM_CLOSE/STREAM_RST、超时、取消或连接断开时一次性结束。
//
// 流式调用按"一条流一个 Span"采集，STREAM_DATA 只累加计数，避免每帧都触发
// 追踪后端上报。end 可能被读循环、超时协程和业务调用方并发触发，用 CAS 保证
// 只生效一次。
type streamTrace struct {
	span       racetrace.Span
	role       string
	dataFrames atomic.Int64
	ended      atomic.Bool
}

// startStreamTrace 为一次流式调用确定 traceId/spanId 并开启 Span。
// 未配置 Tracer 时只返回可透传的 ID，spans 调用为空操作。
func (c *Client) startStreamTrace(ctx context.Context, serviceKey, methodName, role string) (string, string, *streamTrace) {
	traceID, spanID, span := c.startTrace(ctx, serviceKey, methodName)
	if span != nil {
		racetrace.Tag(span, "serviceKey", serviceKey)
		racetrace.Tag(span, "method", methodName)
		racetrace.Tag(span, "streamRole", role)
	}
	return traceID, spanID, &streamTrace{span: span, role: role}
}

// onDataFrame 记录一个 STREAM_DATA 帧，不触发追踪后端 IO。
func (t *streamTrace) onDataFrame() {
	if t != nil && t.span != nil {
		t.dataFrames.Add(1)
	}
}

// end 结束 Span。err 为 nil 表示流正常关闭；重复调用只生效一次。
func (t *streamTrace) end(err error) {
	if t == nil || !t.ended.CompareAndSwap(false, true) {
		return
	}
	racetrace.Tag(t.span, "stream", "true")
	racetrace.Tag(t.span, "streamDataFrames", strconv.FormatInt(t.dataFrames.Load(), 10))
	racetrace.End(t.span, err)
}
