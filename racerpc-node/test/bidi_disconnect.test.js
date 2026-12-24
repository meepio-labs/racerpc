'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const { Server, recvAsync } = require('../server/server.js');
const { Client } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function deferred() {
  let resolve;
  const promise = new Promise((r) => { resolve = r; });
  return { promise, resolve };
}

async function waitFor(predicate, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not met before timeout');
}

// 客户端断开后，阻塞在 recv() 的 bidi handler 必须被唤醒并拿到 NETWORK，
// 否则会话会一直挂在内存里，直到进程退出。
test('node provider bidi handler wakes when client connection drops', async () => {
  const srv = new Server();
  const entered = deferred();
  const exited = deferred();
  let observedError = null;
  srv.registerBidiStream(SERVICE_KEY, 'blockingRecv', {
    newMsg: () => EchoReq.create(),
    handle: async (recv) => {
      entered.resolve();
      try {
        while (true) {
          const msg = await recvAsync(recv);
          if (msg === null) break;
        }
      } catch (e) {
        observedError = e;
      }
      exited.resolve();
    },
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const c = new Client([addr.host, addr.port], { autoReconnect: false });
  try {
    await c.invokeBidiStream(SERVICE_KEY, 'blockingRecv', [], () => EchoResp.create());
    await entered.promise;

    c._sock.destroy();

    await exited.promise;
    assert.ok(observedError, 'handler should receive an error');
    assert.match(String(observedError.message), /NETWORK: connection closed/);
    await waitFor(() => srv.inflight() === 0, 3000);
  } finally {
    c.close();
    await srv.stop();
  }
});
