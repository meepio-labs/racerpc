// Package rpccontext 承载一次 RPC 调用的治理上下文（traceId、spanId、grayTag、
// tenantId 与任意 metadata），并与 RACE 协议 attachments 双向映射。
//
// Java 侧对应 com.meepio.middleware.rpc.protocol.InvocationContext，
// Node 侧对应 racerpc-node/context/context.js，Python 侧对应 racerpc/context.py。
// 四个 SDK 的 attachment key 完全一致，因此在任意语言之间透传的上下文可以互读。
package rpccontext

import "context"

// RACE attachments 中约定的上下文 key。与 Java ProtocolConstants 保持一致。
const (
	TraceIDKey    = "traceId"
	SpanIDKey     = "spanId"
	GrayTagKey    = "grayTag"
	TenantIDKey   = "tenantId"
	AuthTokenKey  = "authToken"
	CallerKey     = "caller"
	ServiceKeyKey = "serviceKey"
	MethodNameKey = "methodName"
)

// Context 是一次调用的治理上下文快照。
//
// Metadata 保存未被 first-class 字段覆盖的其余 attachments。服务端认证通过后
// Caller 会被覆盖为可信主体名，因此 handler 里的 Caller 可以直接作为审计依据。
type Context struct {
	TraceID    string
	SpanID     string
	GrayTag    string
	TenantID   string
	AuthToken  string
	Caller     string
	ServiceKey string
	MethodName string
	// Metadata 为除 first-class 字段外的其余 attachments（含未知扩展 key）。
	Metadata map[string]string
}

// builtin 判断 key 是否由 first-class 字段承载。
func builtin(key string) bool {
	switch key {
	case TraceIDKey, SpanIDKey, GrayTagKey, TenantIDKey,
		AuthTokenKey, CallerKey, ServiceKeyKey, MethodNameKey:
		return true
	}
	return false
}

// FromAttachments 由入站 attachments 构造上下文。first-class key 进入对应字段，
// 其余 key 原样保留在 Metadata 中。
func FromAttachments(attachments map[string]string) Context {
	c := Context{Metadata: map[string]string{}}
	for key, value := range attachments {
		switch key {
		case TraceIDKey:
			c.TraceID = value
		case SpanIDKey:
			c.SpanID = value
		case GrayTagKey:
			c.GrayTag = value
		case TenantIDKey:
			c.TenantID = value
		case AuthTokenKey:
			c.AuthToken = value
		case CallerKey:
			c.Caller = value
		case ServiceKeyKey:
			c.ServiceKey = value
		case MethodNameKey:
			c.MethodName = value
		default:
			c.Metadata[key] = value
		}
	}
	return c
}

// Attachments 输出 RACE attachments。空字段不会写出，避免用空串覆盖下游已有值。
func (c Context) Attachments() map[string]string {
	out := make(map[string]string, len(c.Metadata)+8)
	for key, value := range c.Metadata {
		if builtin(key) {
			continue
		}
		out[key] = value
	}
	put := func(key, value string) {
		if value != "" {
			out[key] = value
		}
	}
	put(TraceIDKey, c.TraceID)
	put(SpanIDKey, c.SpanID)
	put(GrayTagKey, c.GrayTag)
	put(TenantIDKey, c.TenantID)
	put(AuthTokenKey, c.AuthToken)
	put(CallerKey, c.Caller)
	put(ServiceKeyKey, c.ServiceKey)
	put(MethodNameKey, c.MethodName)
	return out
}

// Metadata 合并 first-class 字段与扩展 metadata 后的键值视图（含全部 key）。
func (c Context) All() map[string]string {
	return c.Attachments()
}

type ctxKey struct{}

// New 返回携带 ctx 的 context.Context。
func New(parent context.Context, ctx Context) context.Context {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithValue(parent, ctxKey{}, ctx)
}

// From 读取 context.Context 中的调用上下文。
func From(ctx context.Context) (Context, bool) {
	if ctx == nil {
		return Context{}, false
	}
	c, ok := ctx.Value(ctxKey{}).(Context)
	return c, ok
}

// Metadata 读取 context.Context 中的 attachments；无上下文时返回空 map。
func Metadata(ctx context.Context) map[string]string {
	c, ok := From(ctx)
	if !ok {
		return map[string]string{}
	}
	return c.All()
}

// WithMetadata 把 metadata 合并进 ctx 的调用上下文（覆盖同名 key）。
// 客户端用它做单次调用的透传，例如 traceId/spanId/grayTag/tenantId。
func WithMetadata(ctx context.Context, metadata map[string]string) context.Context {
	current, _ := From(ctx)
	merged := current.Attachments()
	for key, value := range metadata {
		if value == "" {
			delete(merged, key)
			continue
		}
		merged[key] = value
	}
	return New(ctx, FromAttachments(merged))
}

// WithTrace 便捷入口：把 traceId/spanId 写入 ctx。
func WithTrace(ctx context.Context, traceID, spanID string) context.Context {
	return WithMetadata(ctx, map[string]string{TraceIDKey: traceID, SpanIDKey: spanID})
}

// WithTenant 便捷入口：把 tenantId/grayTag 写入 ctx。
func WithTenant(ctx context.Context, tenantID, grayTag string) context.Context {
	return WithMetadata(ctx, map[string]string{TenantIDKey: tenantID, GrayTagKey: grayTag})
}
