'use strict';

// 链路追踪钩子。
// 框架只在调用边界回调 tracer.startSpan(name, traceId, spanId) 与 span.end(err)，
// 不引入任何 APM 依赖。接入 SkyWalking、OpenTelemetry 或自研埋点时实现这两个方法即可。
// traceId/spanId 经 RACE attachments 的 traceId/spanId 键透传，四个 SDK 的 key 完全一致。
//
// 流式调用按"一条流一个 Span"采集，结束时框架会写 stream、streamRole、
// streamDataFrames 三个语义标签。span 实现可选的 tag(key, value) 方法即可接收，
// 不实现则标签静默丢弃，既有 Tracer 无需改动。

const crypto = require('node:crypto');

/** 生成 32 位十六进制 traceId。 */
function newTraceId() { return crypto.randomBytes(16).toString('hex'); }

/** 生成 16 位十六进制 spanId。 */
function newSpanId() { return crypto.randomBytes(8).toString('hex'); }

/** 请求在进入业务 handler 之前被拒绝（认证、限流、背压或方法不存在）。 */
class RejectedError extends Error {
  constructor(message) {
    super(message || 'rpc request rejected before handler');
    this.name = 'RejectedError';
  }
}

/** handler 超时返回给调用方，但业务逻辑可能仍在运行。 */
class HandlerTimeoutError extends Error {
  constructor(message) {
    super(message || 'rpc handler timeout');
    this.name = 'HandlerTimeoutError';
  }
}

module.exports = { newTraceId, newSpanId, RejectedError, HandlerTimeoutError };
