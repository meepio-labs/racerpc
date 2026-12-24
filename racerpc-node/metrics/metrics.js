'use strict';

// Prometheus 指标，命名与标签与 Java/Go/Python 四端一致。
//   rpc_server_requests_total{service,method,result}
//   rpc_server_duration_seconds{service,method}
//   rpc_server_inflight
//   rpc_server_method_inflight{service,method}
//   rpc_server_service_inflight{service}
//   rpc_client_requests_total{service,method,result}
//   rpc_client_duration_seconds{service,method}
//   rpc_governance_ratelimit_total{service,result}
//   rpc_governance_circuit_state{service,state}
//   rpc_governance_fallback_total{service,reason,outcome}

let promClient;
try {
  promClient = require('prom-client');
} catch (e) {
  promClient = null; // 未装 prom-client 时降级为空实现
}

let initialized = false;
let serverRequests, serverDuration, serverInflight;
let serverMethodInflight, serverServiceInflight;
let clientRequests, clientDuration;
let ratelimitTotal, circuitState, fallbackTotal;

function init() {
  if (initialized || !promClient) return;
  const reg = promClient.register;
  // 单测可多次 require；清掉默认 collector 干扰但保留 process 指标可选
  serverRequests = new promClient.Counter({
    name: 'rpc_server_requests_total', help: 'RPC server requests processed',
    labelNames: ['service', 'method', 'result'], registers: [reg],
  });
  serverDuration = new promClient.Histogram({
    name: 'rpc_server_duration_seconds', help: 'RPC server handle duration in seconds',
    labelNames: ['service', 'method'], registers: [reg],
  });
  serverInflight = new promClient.Gauge({
    name: 'rpc_server_inflight', help: 'RPC server in-flight requests', registers: [reg],
  });
  serverMethodInflight = new promClient.Gauge({
    name: 'rpc_server_method_inflight', help: 'RPC server in-flight requests per method',
    labelNames: ['service', 'method'], registers: [reg],
  });
  serverServiceInflight = new promClient.Gauge({
    name: 'rpc_server_service_inflight', help: 'RPC server in-flight requests per service',
    labelNames: ['service'], registers: [reg],
  });
  clientRequests = new promClient.Counter({
    name: 'rpc_client_requests_total', help: 'RPC client requests sent',
    labelNames: ['service', 'method', 'result'], registers: [reg],
  });
  clientDuration = new promClient.Histogram({
    name: 'rpc_client_duration_seconds', help: 'RPC client invoke duration in seconds',
    labelNames: ['service', 'method'], registers: [reg],
  });
  ratelimitTotal = new promClient.Counter({
    name: 'rpc_governance_ratelimit_total', help: 'Rate limiter decisions',
    labelNames: ['service', 'result'], registers: [reg],
  });
  circuitState = new promClient.Gauge({
    name: 'rpc_governance_circuit_state',
    help: 'Circuit breaker state (1 for current state, 0 otherwise)',
    labelNames: ['service', 'state'], registers: [reg],
  });
  fallbackTotal = new promClient.Counter({
    name: 'rpc_governance_fallback_total', help: 'Consumer fallback decisions',
    labelNames: ['service', 'reason', 'outcome'], registers: [reg],
  });
  initialized = true;
}

function serverRequestStart() {
  init();
  if (serverInflight) serverInflight.inc();
}

function serverRequestEnd() {
  init();
  if (serverInflight) serverInflight.dec();
}

function serverRequestDone(service, method, result, startMs) {
  init();
  if (!serverRequests) return;
  serverRequests.labels(service, method, result).inc();
  serverDuration.labels(service, method).observe((Date.now() - startMs) / 1000);
}

// 方法级在途数量（对齐 Java rpc_server_method_inflight）。
function methodInflight(service, method, value) {
  init();
  if (serverMethodInflight) serverMethodInflight.labels(service, method).set(value);
}

// 服务级在途数量（对齐 Java rpc_server_service_inflight）。
function serviceInflight(service, value) {
  init();
  if (serverServiceInflight) serverServiceInflight.labels(service).set(value);
}

function clientRequestDone(service, method, result, startMs) {
  init();
  if (!clientRequests) return;
  clientRequests.labels(service, method, result).inc();
  clientDuration.labels(service, method).observe((Date.now() - startMs) / 1000);
}

function ratelimitDecision(service, result) {
  init();
  if (ratelimitTotal) ratelimitTotal.labels(service, result).inc();
}

const CIRCUIT_STATES = ['closed', 'open', 'half_open'];

// 当前态置 1，其余态置 0，恢复后不会残留旧状态为 1。
function circuitStateMetric(service, state) {
  init();
  if (!circuitState) return;
  for (const candidate of CIRCUIT_STATES) {
    circuitState.labels(service, candidate).set(candidate === state ? 1 : 0);
  }
}

function fallbackDecision(service, reason, outcome) {
  init();
  if (fallbackTotal) fallbackTotal.labels(service, reason, outcome).inc();
}

// HTTP /metrics handler（兼容原生 http.ServerResponse）
// prom-client v15 的 register.metrics() 返回 Promise，需异步处理。
async function metricsHandler(req, res) {
  init();
  if (!promClient) {
    res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4' });
    res.end('');
    return;
  }
  const body = await promClient.register.metrics();
  res.writeHead(200, { 'Content-Type': promClient.register.contentType });
  res.end(body);
}

async function render() {
  init();
  return promClient ? await promClient.register.metrics() : '';
}

module.exports = {
  init,
  serverRequestStart, serverRequestEnd, serverRequestDone,
  methodInflight, serviceInflight,
  clientRequestDone, ratelimitDecision, circuitState: circuitStateMetric,
  fallbackDecision,
  metricsHandler, render,
};
