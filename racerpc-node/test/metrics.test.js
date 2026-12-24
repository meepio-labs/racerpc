'use strict';

const test = require('node:test');
const assert = require('node:assert');
const http = require('node:http');

const metrics = require('../metrics/metrics.js');

test('all four-language-parity metrics exposed via /metrics', async () => {
  metrics.init();
  metrics.serverRequestStart();
  metrics.serverRequestDone('svc.A', 'echo', 'success', Date.now());
  metrics.serverRequestEnd();
  metrics.clientRequestDone('svc.A', 'echo', 'error', Date.now());
  metrics.ratelimitDecision('svc.B', 'limit');
  metrics.ratelimitDecision('svc.B', 'allow');
  metrics.circuitState('svc.B', 'open');

  const body = await metrics.render();
  for (const want of [
    'rpc_server_requests_total{',
    'rpc_server_duration_seconds_bucket{',
    'rpc_server_inflight ',
    'rpc_client_requests_total{',
    'rpc_client_duration_seconds_bucket{',
    'rpc_governance_ratelimit_total{',
    'rpc_governance_circuit_state{',
    'result="success"',
    'result="error"',
    'result="limit"',
    'result="allow"',
    'state="open"',
    'service="svc.A"',
    'service="svc.B"',
  ]) {
    assert.ok(body.includes(want), `missing ${want} in metrics:\n${body}`);
  }
});

test('circuit state gauge clears the previous state', async () => {
  metrics.circuitState('svc.Z', 'open');
  metrics.circuitState('svc.Z', 'closed');
  const body = await metrics.render();
  const value = (state) => {
    const match = body.match(new RegExp('rpc_governance_circuit_state\\{service="svc\\.Z",state="' + state + '"\\} (\\d+)'));
    return match ? Number(match[1]) : null;
  };
  assert.strictEqual(value('closed'), 1);
  assert.strictEqual(value('open'), 0, 'stale open series must be reset');
  assert.strictEqual(value('half_open'), 0);
});

test('/metrics HTTP handler serves same content', async () => {
  const server = http.createServer((req, res) => {
    if (req.url === '/metrics') { metrics.metricsHandler(req, res); return; }
    res.writeHead(404); res.end();
  });
  await new Promise((r) => server.listen(0, r));
  const port = server.address().port;
  let body = '';
  await new Promise((resolve, reject) => {
    http.get(`http://127.0.0.1:${port}/metrics`, (res) => {
      res.on('data', (c) => body += c);
      res.on('end', resolve);
    }).on('error', reject);
  });
  await new Promise((r) => server.close(r));
  assert.ok(body.includes('rpc_server_requests_total'));
});
