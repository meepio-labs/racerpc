'use strict';

// 链路追踪钩子：客户端/服务端 span 回调与 traceId/spanId 透传。
const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Client } = require('../client/client');
const { Server } = require('../server/server');
const tracing = require('../tracing');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

class RecordingTracer {
  constructor() { this.spans = []; }

  startSpan(name, traceId, spanId) {
    const span = { name, traceId, spanId, error: undefined, ended: 0 };
    this.spans.push(span);
    return { end: (err) => { span.ended += 1; span.error = err; } };
  }
}

async function startServer(t, tracer) {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ message: 'ok', from: 'node' }));
  if (tracer) srv.setTracer(tracer);
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => srv.stop());
  return srv;
}

test('client creates trace ids and propagates them to provider', { timeout: 4000 }, async (t) => {
  const srv = await startServer(t);
  const tracer = new RecordingTracer();
  const c = new Client(['127.0.0.1', srv.actualAddr().port], { tracer });
  t.after(() => c.close());

  await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp);

  assert.equal(tracer.spans.length, 1);
  const span = tracer.spans[0];
  assert.equal(span.name, SERVICE_KEY + '#echo');
  assert.match(span.traceId, /^[0-9a-f]{32}$/);
  assert.match(span.spanId, /^[0-9a-f]{16}$/);
  assert.equal(span.ended, 1);
  assert.equal(span.error, null);
});

test('client reuses upstream ids from call metadata', { timeout: 4000 }, async (t) => {
  const srv = await startServer(t);
  const tracer = new RecordingTracer();
  const c = new Client(['127.0.0.1', srv.actualAddr().port], { tracer });
  t.after(() => c.close());

  await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp,
    { metadata: { traceId: 'upstream-trace', spanId: 'upstream-span' } });

  const span = tracer.spans[0];
  assert.equal(span.traceId, 'upstream-trace');
  assert.equal(span.spanId, 'upstream-span');
});

test('client records call error on the span', { timeout: 4000 }, async (t) => {
  const srv = await startServer(t);
  const tracer = new RecordingTracer();
  const c = new Client(['127.0.0.1', srv.actualAddr().port], { tracer });
  t.after(() => c.close());

  await assert.rejects(
    c.call(SERVICE_KEY, 'missing', [EchoReq.create({ message: 'hi' })], EchoResp),
  );
  assert.equal(tracer.spans.length, 1);
  assert.equal(tracer.spans[0].ended, 1);
  assert.ok(tracer.spans[0].error instanceof Error);
});

test('client without tracer still sends a generated traceId', { timeout: 4000 }, async (t) => {
  let seenTraceId = null;
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes, ctx) => {
    seenTraceId = ctx.traceId;
    return EchoResp.create({ message: 'ok', from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => srv.stop());
  const c = new Client(['127.0.0.1', srv.actualAddr().port]);
  t.after(() => c.close());

  await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp);
  assert.match(seenTraceId, /^[0-9a-f]{32}$/);
});

test('server span covers the handler and reuses upstream traceId', { timeout: 4000 }, async (t) => {
  const tracer = new RecordingTracer();
  let seenSpanId = null;
  const srv = new Server();
  srv.setTracer(tracer);
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes, ctx) => {
    seenSpanId = ctx.spanId;
    return EchoResp.create({ message: 'ok', from: 'node' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => srv.stop());
  const c = new Client(['127.0.0.1', srv.actualAddr().port]);
  t.after(() => c.close());

  await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp,
    { metadata: { traceId: 'trace-from-upstream' } });

  assert.equal(tracer.spans.length, 1);
  const span = tracer.spans[0];
  assert.equal(span.name, SERVICE_KEY + '#echo');
  assert.equal(span.traceId, 'trace-from-upstream');
  assert.equal(span.spanId, seenSpanId);
  assert.equal(span.ended, 1);
  assert.equal(span.error, null);
});

test('server rejected request ends span with RejectedError', { timeout: 4000 }, async (t) => {
  const tracer = new RecordingTracer();
  const srv = await startServer(t, tracer);
  const c = new Client(['127.0.0.1', srv.actualAddr().port]);
  t.after(() => c.close());

  await assert.rejects(
    c.call(SERVICE_KEY, 'missing', [EchoReq.create({ message: 'hi' })], EchoResp),
  );
  assert.equal(tracer.spans.length, 1);
  assert.equal(tracer.spans[0].ended, 1);
  assert.ok(tracer.spans[0].error instanceof tracing.RejectedError);
});
