'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server, recvAsync, StreamCancelledError } = require('../server/server.js');
const { Client } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

// bidi echo：server 把收到的每条消息 echo 回 client。
test('node bidi self loop', async () => {
  const srv = new Server();
  srv.registerBidiStream(SERVICE_KEY, 'bidiEcho', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      while (true) {
        const msg = await recvAsync(recv);
        if (msg === null) break; // client CloseSend
        sender.send(EchoResp.create({ message: msg.message, from: 'bidi-echo' }));
      }
      sender.close();
    },
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'bidiEcho', [], () => EchoResp.create());
    const msgs = ['m1', 'm2', 'm3'];
    for (const m of msgs) {
      bs.send(EchoReq.create({ message: m }));
      const resp = await bs.recv();
      assert.strictEqual(resp.message, m);
      assert.strictEqual(resp.from, 'bidi-echo');
    }
    bs.closeSend();
    const tail = await bs.recv();
    assert.strictEqual(tail, null); // EOF
    c.close();
  } finally {
    srv.stop();
  }
});

// client-streaming：client 发 3 条后 CloseSend，server 汇总回单条响应。
test('node client stream self loop', async () => {
  const srv = new Server();
  srv.registerBidiStream(SERVICE_KEY, 'sum', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      let count = 0;
      while (true) {
        const msg = await recvAsync(recv);
        if (msg === null) break;
        count++;
      }
      sender.send(EchoResp.create({ message: String(count), from: 'client-stream-sum' }));
      sender.close();
    },
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'sum', [], () => EchoResp.create());
    for (let i = 0; i < 3; i++) {
      bs.send(EchoReq.create({ message: 'x' }));
    }
    bs.closeSend();
    const resp = await bs.recv();
    assert.strictEqual(resp.from, 'client-stream-sum');
    assert.strictEqual(resp.message, '3');
    const tail = await bs.recv();
    assert.strictEqual(tail, null); // EOF
    c.close();
  } finally {
    srv.stop();
  }
});

// server-streaming：server 推 3 条。
test('node server stream self loop', async () => {
  const srv = new Server();
  srv.registerStream(SERVICE_KEY, 'ss', async (paramTypes, paramBytes, sender) => {
    for (const m of ['s1', 's2', 's3']) {
      sender.send(EchoResp.create({ message: m, from: 'server-stream' }));
    }
    sender.close();
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'ss',
      [EchoReq.create({ message: 'go' })], () => EchoResp.create());
    const got = [];
    while (true) {
      const r = await bs.recv();
      if (r === null) break;
      got.push(r.message);
    }
    assert.deepStrictEqual(got, ['s1', 's2', 's3']);
    c.close();
  } finally {
    srv.stop();
  }
});

// 客户端 close() 发 STREAM_RST：Provider 停止推送，send 抛 StreamCancelledError。
test('node server stream cancelled by client reset', async () => {
  const srv = new Server();
  let cancelled = false;
  let afterCancel = null;
  srv.registerStream(SERVICE_KEY, 'slow', async (paramTypes, paramBytes, sender) => {
    for (let i = 0; i < 500; i++) {
      if (sender.isCancelled()) {
        cancelled = true;
        try {
          sender.send(EchoResp.create({ message: 'late' }));
        } catch (e) {
          afterCancel = e;
        }
        return;
      }
      sender.send(EchoResp.create({ message: 't' + i, from: 'slow' }));
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    sender.close();
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'slow',
      [EchoReq.create({ message: 'go' })], () => EchoResp.create());
    const first = await bs.recv();
    assert.ok(first, 'expected first stream message');
    bs.close();
    const deadline = Date.now() + 3000;
    while (!cancelled && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    assert.ok(cancelled, 'provider did not observe cancellation');
    assert.ok(afterCancel instanceof StreamCancelledError,
      'send after cancel should throw StreamCancelledError, got: ' + afterCancel);
    c.close();
  } finally {
    srv.stop();
  }
});

// bidi handler 在 recv 处收到客户端取消，而不是一直阻塞。
test('node bidi handler observes client reset', async () => {
  const srv = new Server();
  let observed = null;
  srv.registerBidiStream(SERVICE_KEY, 'hold', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      try {
        await recvAsync(recv);
      } catch (e) {
        observed = e;
      }
      sender.close();
    },
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    const bs = await c.invokeBidiStream(SERVICE_KEY, 'hold', [], () => EchoResp.create());
    bs.close();
    const deadline = Date.now() + 3000;
    while (!observed && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    assert.ok(observed, 'bidi handler was not woken up by client reset');
    assert.match(String(observed.message), /client cancelled/);
    c.close();
  } finally {
    srv.stop();
  }
});
