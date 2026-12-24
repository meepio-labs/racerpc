"""一次 RPC 调用的治理上下文（traceId/spanId/grayTag/tenantId + 任意 metadata）。

与 RACE attachments 双向映射。Java 侧对应 InvocationContext，Go 侧对应
racerpc-go/rpccontext，Node 侧对应 racerpc-node/context/context.js，
四端 attachment key 完全一致，因此跨语言透传的上下文可以互读。
"""

import contextvars

TRACE_ID = "traceId"
SPAN_ID = "spanId"
GRAY_TAG = "grayTag"
TENANT_ID = "tenantId"
AUTH_TOKEN = "authToken"
CALLER = "caller"
SERVICE_KEY = "serviceKey"
METHOD_NAME = "methodName"

_BUILTIN = frozenset([TRACE_ID, SPAN_ID, GRAY_TAG, TENANT_ID,
                      AUTH_TOKEN, CALLER, SERVICE_KEY, METHOD_NAME])


class CallContext:
    """一次调用的上下文快照。

    metadata 保存未被 first-class 字段覆盖的其余 attachments。服务端认证通过后
    caller 会被覆盖为可信主体名，因此 handler 里的 caller 可以直接作为审计依据。
    """

    __slots__ = ("trace_id", "span_id", "gray_tag", "tenant_id",
                 "auth_token", "caller", "service_key", "method_name", "metadata")

    def __init__(self, trace_id="", span_id="", gray_tag="", tenant_id="",
                 auth_token="", caller="", service_key="", method_name="",
                 metadata=None):
        self.trace_id = trace_id or ""
        self.span_id = span_id or ""
        self.gray_tag = gray_tag or ""
        self.tenant_id = tenant_id or ""
        self.auth_token = auth_token or ""
        self.caller = caller or ""
        self.service_key = service_key or ""
        self.method_name = method_name or ""
        self.metadata = dict(metadata or {})

    @classmethod
    def from_attachments(cls, attachments):
        """由入站 attachments 构造上下文。"""
        ctx = cls()
        for key, value in (attachments or {}).items():
            if key == TRACE_ID:
                ctx.trace_id = value
            elif key == SPAN_ID:
                ctx.span_id = value
            elif key == GRAY_TAG:
                ctx.gray_tag = value
            elif key == TENANT_ID:
                ctx.tenant_id = value
            elif key == AUTH_TOKEN:
                ctx.auth_token = value
            elif key == CALLER:
                ctx.caller = value
            elif key == SERVICE_KEY:
                ctx.service_key = value
            elif key == METHOD_NAME:
                ctx.method_name = value
            else:
                ctx.metadata[key] = value
        return ctx

    def attachments(self):
        """输出 RACE attachments；空字段不写出，避免用空串覆盖下游已有值。"""
        out = {k: v for k, v in self.metadata.items() if k not in _BUILTIN}
        for key, value in ((TRACE_ID, self.trace_id), (SPAN_ID, self.span_id),
                           (GRAY_TAG, self.gray_tag), (TENANT_ID, self.tenant_id),
                           (AUTH_TOKEN, self.auth_token), (CALLER, self.caller),
                           (SERVICE_KEY, self.service_key),
                           (METHOD_NAME, self.method_name)):
            if value:
                out[key] = value
        return out

    def all(self):
        """first-class 字段 + 扩展 metadata 的合并视图，供 handler 直接查阅。"""
        merged = self.attachments()
        merged.update(self.metadata)
        return merged

    def __repr__(self):
        return ("CallContext(trace_id=%r, span_id=%r, gray_tag=%r, tenant_id=%r, "
                "caller=%r, service_key=%r, method_name=%r, metadata=%r)" % (
                    self.trace_id, self.span_id, self.gray_tag, self.tenant_id,
                    self.caller, self.service_key, self.method_name, self.metadata))


_current = contextvars.ContextVar("racerpc_call_context", default=None)


def current():
    """读取当前线程/协程的调用上下文；无上下文时返回 None。"""
    return _current.get()


class use:
    """上下文管理器：在 with 块内把 ctx 绑定到 current()。

        with context.use(ctx):
            handle(...)
    """

    def __init__(self, ctx):
        self._ctx = ctx
        self._token = None

    def __enter__(self):
        self._token = _current.set(self._ctx)
        return self._ctx

    def __exit__(self, exc_type, exc, tb):
        _current.reset(self._token)
        return False


def copy_context():
    """复制当前 contextvars 上下文，供 worker 线程继承调用上下文。"""
    return contextvars.copy_context()


def run_in(copied, fn, *args, **kwargs):
    """在复制出来的上下文里执行 fn（线程池/worker 线程使用）。"""
    copied.run(fn, *args, **kwargs)
