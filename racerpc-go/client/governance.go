package client

import (
	"context"

	"github.com/meepio-labs/racerpc/racerpc-go/governance"
	"google.golang.org/protobuf/proto"
)

// CallWithGovernance 带超时 + 重试 + 熔断的调用。
// 每次尝试复用 CallCtx，由同一 ctx 控制整体 deadline，并在超时时清理
// 当前 requestId 对应的 pending 响应通道。
func (c *Client) CallWithGovernance(ctx context.Context, key, methodName string,
	args []proto.Message, out proto.Message, opts governance.CallOptions) error {
	call := func(ctx context.Context, o proto.Message) error {
		return c.CallCtx(ctx, key, methodName, args, o)
	}
	return governance.InvokeWithGovernance(ctx, key, opts, call, out)
}
