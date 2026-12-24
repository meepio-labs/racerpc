'use strict';

// Client 治理包装：在底层 call 外包熔断 + 重试 + 超时，对齐 Go CallWithGovernance 与 Python call_with_governance。

const {
  CallOptions,
  defaultCallOptions,
  invokeWithGovernance,
  GovernanceError,
  CircuitOpenError,
} = require('./retry.js');

// client: racerpc-node Client，key 是治理维度（通常为 serviceKey）。
// opts 缺省时按 failfast + 3s 超时执行。
async function callWithGovernance(client, key, serviceKey, methodName, args, outCtor, opts) {
  const options = opts instanceof CallOptions ? opts : new CallOptions(opts || defaultCallOptions());
  try {
    return await invokeWithGovernance(key, options,
      (remainingMs) => client.call(serviceKey, methodName, args, outCtor,
        remainingMs === undefined ? undefined : { timeoutMs: remainingMs }));
  } catch (error) {
    if (error instanceof CircuitOpenError) throw error;
    // 解包治理层：底层已是 RpcError 等业务异常时直接抛原异常
    if (error instanceof GovernanceError && error.cause) throw error.cause;
    throw error;
  }
}

module.exports = { callWithGovernance };
