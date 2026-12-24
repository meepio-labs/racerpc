'use strict';

// 流式链路追踪：一条流一个 Span，数据帧只计数，拒绝/取消都要留下已结束的 Span。
const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Client } = require('../client/client');
const { Server, recvAsync } = require('../server/server');
const tracing = require('../tracing');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

class TaggingTracer {
  constructor() { this.spans = []; }

  startSpan(name, traceId, spanId) {
    const span = { name, traceId, spanId, tags: {}, ended: 0, error: undefined };
    this.spans.push(span);
    return {
      tag: (key, value) => { span.tags[key] = value; },
      end: (err) => { span.ended += 1; span.error = err; },
    };
  }
}

async function waitFor(cond, what) {
  const deadline = Date.now() + 3000;
  while (Date.now() < deadline) {
    if (cond()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error('timed out waiting for ' + what);
}

function bidiEchoHandler() {
  return {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      while (true) {
        const msg = await recvAsync(recv);
        if (msg === null) break; // client CloseSend
        sender.send(EchoResp.create({ message: msg.message, from: 'bidi-echo' }));
      }
    },
  };
}

test('stream tracing covers consumer and provider spans', { timeout: 6000 }, async (t) => {
  const serverTracer = new TaggingTracer();
  const clientTracer = new TaggingTracer();
  const srv = new Server();
  srv.registerBidiStream(SERVICE_KEY, 'bidiEcho', bidiEchoHandler());
  srv.setTracer(serverTracer);
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => srv.stop());

  const c = new Client(['127.0.0.1', srv.actualAddr().port], { tracer: clientTracer });
  t.after(() => c.close());

  const bs = await c.invokeBidiStream(SERVICE_KEY, 'bidiEcho', [], () => EchoResp.create());
  for (const m of ['m1', 'm2']) {
    bs.send(EchoReq.create({ message: m }));
    const resp = await bs.recv();
    assert.equal(resp.message, m);
  }
  bs.closeSend();
  assert.equal(await bs.recv(), null);

  await waitFor(() => serverTracer.spans.length === 1 && serverTracer.spans[0].ended > 0,
    'provider span to end');
  assert.equal(clientTracer.spans.length, 1);
  assert.equal(serverTracer.spans.length, 1);

  const consumer = clientTracer.spans[0];
  assert.equal(consumer.name, SERVICE_KEY + '#bidiEcho');
  assert.equal(consumer.ended, 1);
  assert.equal(consumer.error, null);
  assert.equal(consumer.tags.stream, 'true');
  assert.equal(consumer.tags.streamRole, 'consumer');
  assert.equal(consumer.tags.streamDataFrames, '2');

  const provider = serverTracer.spans[0];
  assert.equal(provider.name, SERVICE_KEY + '#bidiEcho');
  assert.equal(provider.ended, 1);
  assert.equal(provider.error, null);
  assert.equal(provider.tags.stream, 'true');
  assert.equal(provider.tags.streamRole, 'provider');
  assert.equal(provider.tags.streamDataFrames, '2');
  // 同一条链路：Provider 沿用 Consumer 生成的 traceId。
  assert.equal(provider.traceId, consumer.traceId);
});

test('stream tracing records provider rejection before RST', { timeout: 6000 }, async (t) => {
  const serverTracer = new TaggingTracer();
  const srv = new Server();
  srv.setTracer(serverTracer);
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => srv.stop());

  const c = new Client(['127.0.0.1', srv.actualAddr().port]);
  t.after(() => c.close());

  const bs = await c.invokeBidiStream(SERVICE_KEY, 'ghost', [], () => EchoResp.create());
  await assert.rejects(() => bs.recv());

  await waitFor(() => serverTracer.spans.length === 1 && serverTracer.spans[0].ended > 0,
    'rejection span to end');
  const span = serverTracer.spans[0];
  assert.equal(span.name, SERVICE_KEY + '#ghost');
  assert.equal(span.ended, 1);
  assert.equal(span.tags.stream, 'true');
  assert.equal(span.tags.streamRole, 'provider');
  assert.equal(span.tags.streamDataFrames, '0');
  assert.ok(span.error instanceof tracing.RejectedError, 'rejection should end with RejectedError');
});

test('stream tracing ends spans when client cancels', { timeout: 6000 }, async (t) => {
  const serverTracer = new TaggingTracer();
  const clientTracer = new TaggingTracer();
  const srv = new Server();
  srv.registerBidiStream(SERVICE_KEY, 'bidiEcho', bidiEchoHandler());
  srv.setTracer(serverTracer);
  await srv.start({ host: '127.0.0.1', port: 0 });
  t.after(() => srv.stop());

  const c = new Client(['127.0.0.1', srv.actualAddr().port], { tracer: clientTracer });
  t.after(() => c.close());

  const bs = await c.invokeBidiStream(SERVICE_KEY, 'bidiEcho', [], () => EchoResp.create());
  bs.send(EchoReq.create({ message: 'm1' }));
  await bs.recv();
  bs.close();

  assert.equal(clientTracer.spans[0].ended, 1);
  assert.ok(clientTracer.spans[0].error, 'consumer span should record the local cancel');
  assert.equal(clientTracer.spans[0].tags.streamDataFrames, '1');

  await waitFor(() => serverTracer.spans.length === 1 && serverTracer.spans[0].ended > 0,
    'provider span to end after cancel');
  assert.equal(serverTracer.spans[0].ended, 1);
  assert.ok(serverTracer.spans[0].error, 'provider span should record the cancellation');
});
