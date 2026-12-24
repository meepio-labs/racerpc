"""Client 治理包装：在底层 call 外包熔断 + 重试 + 超时，对齐 Go client.CallWithGovernance。"""
from .governance import (
    CallOptions,
    default_call_options,
    invoke_with_governance,
    GovernanceError,
    CircuitOpenError,
)


def call_with_governance(client, key, service_key, method_name, args, out=None, opts=None):
    """带治理的调用。

    client: racerpc.client.Client
    key: 治理 key（通常是 service_key），熔断/限流按此维度
    opts: CallOptions；None 用默认 failfast 3s
    返回 out（与 client.call 一致）。
    """
    if opts is None:
        opts = default_call_options()

    def _call(timeout=None):
        return client.call(service_key, method_name, args, out, timeout=timeout)

    try:
        return invoke_with_governance(key, opts, _call)
    except CircuitOpenError:
        raise
    except GovernanceError as e:
        # 解包：底层已是 RpcError 时直接抛原异常
        cause = e.__cause__
        if cause is not None and isinstance(cause, Exception):
            raise cause
        raise
