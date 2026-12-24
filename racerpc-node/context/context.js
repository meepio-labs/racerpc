'use strict';

// 一次 RPC 调用的治理上下文（traceId/spanId/grayTag/tenantId + 任意 metadata），
// 与 RACE attachments 双向映射。Java 侧对应 InvocationContext，Go 侧对应
// racerpc-go/rpccontext，Python 侧对应 racerpc/context.py，四端 key 完全一致。

const { AsyncLocalStorage } = require('node:async_hooks');

const TRACE_ID = 'traceId';
const SPAN_ID = 'spanId';
const GRAY_TAG = 'grayTag';
const TENANT_ID = 'tenantId';
const AUTH_TOKEN = 'authToken';
const CALLER = 'caller';
const SERVICE_KEY = 'serviceKey';
const METHOD_NAME = 'methodName';

const BUILTIN = new Set([TRACE_ID, SPAN_ID, GRAY_TAG, TENANT_ID,
  AUTH_TOKEN, CALLER, SERVICE_KEY, METHOD_NAME]);

class CallContext {
  constructor(fields) {
    fields = fields || {};
    this.traceId = fields.traceId || '';
    this.spanId = fields.spanId || '';
    this.grayTag = fields.grayTag || '';
    this.tenantId = fields.tenantId || '';
    this.authToken = fields.authToken || '';
    this.caller = fields.caller || '';
    this.serviceKey = fields.serviceKey || '';
    this.methodName = fields.methodName || '';
    // 除 first-class 字段外的其余 attachments（含未知扩展 key）。
    this.metadata = Object.assign({}, fields.metadata || {});
  }

  /** 由入站 attachments 构造上下文。 */
  static fromAttachments(attachments) {
    const ctx = new CallContext();
    for (const [key, value] of Object.entries(attachments || {})) {
      switch (key) {
        case TRACE_ID: ctx.traceId = value; break;
        case SPAN_ID: ctx.spanId = value; break;
        case GRAY_TAG: ctx.grayTag = value; break;
        case TENANT_ID: ctx.tenantId = value; break;
        case AUTH_TOKEN: ctx.authToken = value; break;
        case CALLER: ctx.caller = value; break;
        case SERVICE_KEY: ctx.serviceKey = value; break;
        case METHOD_NAME: ctx.methodName = value; break;
        default: ctx.metadata[key] = value; break;
      }
    }
    return ctx;
  }

  /** 输出 RACE attachments；空字段不写出，避免用空串覆盖下游已有值。 */
  attachments() {
    const out = {};
    for (const [key, value] of Object.entries(this.metadata)) {
      if (!BUILTIN.has(key)) out[key] = value;
    }
    const put = (key, value) => { if (value) out[key] = value; };
    put(TRACE_ID, this.traceId);
    put(SPAN_ID, this.spanId);
    put(GRAY_TAG, this.grayTag);
    put(TENANT_ID, this.tenantId);
    put(AUTH_TOKEN, this.authToken);
    put(CALLER, this.caller);
    put(SERVICE_KEY, this.serviceKey);
    put(METHOD_NAME, this.methodName);
    return out;
  }

  /** first-class 字段 + 扩展 metadata 的合并视图，供 handler 直接查阅。 */
  all() {
    return Object.assign(this.attachments(), this.metadata);
  }
}

const storage = new AsyncLocalStorage();

/**
 * 在指定上下文中执行 fn（同步或返回 Promise）。服务端在 handler 调用时用它
 * 绑定上下文，handler 内任意深度的异步代码都可以通过 current() 读回。
 */
function runWith(context, fn) {
  return storage.run(context, fn);
}

/** 读取当前异步上下文；无上下文时返回 null。 */
function current() {
  return storage.getStore() || null;
}

module.exports = {
  CallContext,
  runWith,
  current,
  TRACE_ID,
  SPAN_ID,
  GRAY_TAG,
  TENANT_ID,
  AUTH_TOKEN,
  CALLER,
  SERVICE_KEY,
  METHOD_NAME,
};
