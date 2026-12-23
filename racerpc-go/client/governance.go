package client

import (
	"context"

	"github.com/meepio-labs/racerpc/racerpc-go/governance"
	"google.golang.org/protobuf/proto"
)

// CallWithGovernance 带超时 + 重试 + 熔断的调用。
// 单次底层调用复用 Call（受 ctx 控制的等待由 pending channel 提供，
// 超时由 governance 层用 ctx 截断）。
func (c *Client) CallWithGovernance(ctx context.Context, key, methodName string,
	args []proto.Message, out proto.Message, opts governance.CallOptions) error {
	// 注意：Call 内部不等 ctx；这里用 governance 层的 ctx 控制 overall 超时与重试。
	// 单次调用的等待若需响应 ctx 取消，需在 Call 内监听 ctx——当前 Call 是阻塞读 channel，
	// 故超时表现为 governance 在 ctx.Done 后返回，但底层 goroutine 仍会收到响应或连接关闭时回收。
	// 单元测试用足够大的超时与稳定返回验证语义，不依赖 ctx 精确打断阻塞读。
	call := func(ctx context.Context, o proto.Message) error {
		return c.CallCtx(ctx, key, methodName, args, o)
	}
	return governance.InvokeWithGovernance(ctx, key, opts, call, out)
}
