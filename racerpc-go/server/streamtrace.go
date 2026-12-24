package server

import (
	"strconv"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/racetrace"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
)

// startStreamSpan 开启 Provider 侧流式 Span。traceId/spanId 沿用 STREAM_OPEN
// attachments 里的上游值，缺失时本端生成，返回值同时用于写 handler 上下文，
// 让 handler 里发起的下游调用延续同一条链路。
func (s *Server) startStreamSpan(f *frame.Frame, service, method string) (span racetrace.Span, traceID, spanID string) {
	traceID = f.Attachments[rpccontext.TraceIDKey]
	if traceID == "" {
		traceID = racetrace.NewTraceID()
	}
	spanID = f.Attachments[rpccontext.SpanIDKey]
	if spanID == "" {
		spanID = racetrace.NewSpanID()
	}
	span = s.startSpan(service+"#"+method, traceID, spanID)
	if span != nil {
		racetrace.Tag(span, "serviceKey", service)
		racetrace.Tag(span, "method", method)
		racetrace.Tag(span, "streamRole", "provider")
	}
	return span, traceID, spanID
}

// endStreamSpan 结束 Provider 侧流式 Span：先写 stream 标签与已发送数据帧数量，
// 再按通用语义记录终止原因。failure 为 nil 表示流正常关闭。
func endStreamSpan(span racetrace.Span, sender *StreamSender, failure error) {
	if span == nil {
		return
	}
	sent := int32(0)
	if sender != nil {
		sent = sender.DataFrames()
	}
	racetrace.Tag(span, "stream", "true")
	racetrace.Tag(span, "streamDataFrames", strconv.FormatInt(int64(sent), 10))
	racetrace.End(span, failure)
}

// streamSpanFailure 汇总一条流的终止原因：handler 错误优先，其次是客户端取消
// 或连接断开。返回 nil 表示流按协议正常关闭。
func streamSpanFailure(handlerErr error, sender *StreamSender) error {
	if handlerErr != nil {
		return handlerErr
	}
	if sender != nil && sender.Cancelled() {
		return ErrStreamCancelled
	}
	return nil
}

// traceStreamRejected 在回写 STREAM_RST 之前，用一个以拒绝原因收尾的短 Span
// 记录准入失败。拒绝发生在 handler 之前，因此 Span 只有开始和结束，没有数据帧。
// service/method 为空时回退到 STREAM_OPEN attachments，覆盖请求体解析失败的场景。
func (s *Server) traceStreamRejected(f *frame.Frame, service, method, code, message string) {
	if service == "" {
		service = f.Attachments[rpccontext.ServiceKeyKey]
	}
	if method == "" {
		method = f.Attachments[rpccontext.MethodNameKey]
	}
	if service == "" || method == "" {
		return
	}
	span, _, _ := s.startStreamSpan(f, service, method)
	endStreamSpan(span, nil, &racetrace.RejectedError{Code: code, Message: message})
}
