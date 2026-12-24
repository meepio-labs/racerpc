package server

import (
	"context"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
)

// callContext 由入站帧构造 handler 可见的调用上下文。
// 认证通过时 caller 用可信 principal 覆盖，避免 handler 读到调用方自报的身份。
// 流式调用不附加 deadline：流本身有自己的结束信号，用 handlerTimeout 截断会误伤长流。
func (s *Server) callContext(f *frame.Frame, service, method, principal string) context.Context {
	callCtx := rpccontext.FromAttachments(f.Attachments)
	if principal != "" {
		callCtx.Caller = principal
	}
	callCtx.ServiceKey = service
	callCtx.MethodName = method
	return rpccontext.New(context.Background(), callCtx)
}
