"""链路追踪钩子。

框架只在调用边界回调 ``Tracer.start_span`` / ``Span.end``，不引入任何 APM 依赖。
接入 SkyWalking、OpenTelemetry 或自研埋点时实现这两个类即可。

traceId/spanId 经 RACE attachments 的 traceId/spanId 键透传，与 Java、Go、Node
三个 SDK 完全一致，因此任意语言之间的调用链可以互相串联。
"""

import secrets

TRACE_ID_HEADER = "traceId"
SPAN_ID_HEADER = "spanId"


class Span:
    """一次调用的追踪片段。``end`` 只会被调用一次，error 为 None 表示成功。"""

    def end(self, error=None):
        raise NotImplementedError


class Tracer:
    """创建 Span。``start_span`` 在调用线程同步执行，实现里不要做阻塞 IO。"""

    def start_span(self, name, trace_id, span_id):
        """name 形如 serviceKey#methodName；trace_id 一定非空。"""
        raise NotImplementedError


class RejectedError(RuntimeError):
    """请求在进入业务 handler 之前被拒绝（认证、限流、背压或方法不存在）。"""


class HandlerTimeoutError(RuntimeError):
    """handler 超时返回给调用方，但业务线程仍在运行。"""


def new_trace_id():
    """生成 32 位十六进制 traceId。"""
    return secrets.token_hex(16)


def new_span_id():
    """生成 16 位十六进制 spanId。"""
    return secrets.token_hex(8)
