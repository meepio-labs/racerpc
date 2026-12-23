'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const net = require('node:net');

const {
  Frame, encode, decode, FRAME_REQUEST, FRAME_RESPONSE, CONSISTENCY_AP,
  SERIALIZE_HESSIAN2, ShortReadError,
} = require('../frame/frame.js');
const { Server } = require('../server/server.js');
const wire = require('../wire/wire.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';

// 直接走 TCP，绕过 Client 的 protobuf 绑定，模拟只懂 HESSIAN2 的异语言调用方。
test('node server rejects unsupported serializer before parsing body', async () => {
  const srv = new Server();
  let called = false;
  srv.register(SERVICE_KEY, 'echo', async () => {
    called = true;
    return null;
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const sock = net.connect(addr.port, addr.host);
  try {
    await new Promise((resolve, reject) => {
      sock.once('connect', resolve);
      sock.once('error', reject);
    });
    const req = new Frame({
      frameType: FRAME_REQUEST,
      serializeType: SERIALIZE_HESSIAN2,
      consistencyLevel: CONSISTENCY_AP,
      requestId: 42,
      body: Buffer.from('not-a-protobuf-request'),
    });
    sock.write(encode(req));

    const resp = await new Promise((resolve, reject) => {
      let buf = Buffer.alloc(0);
      const onData = (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        try {
          const result = decode(buf);
          sock.off('data', onData);
          resolve(result.frame);
        } catch (e) {
          if (!(e instanceof ShortReadError)) {
            sock.off('data', onData);
            reject(e);
          }
        }
      };
      sock.on('data', onData);
      sock.once('error', reject);
    });

    assert.strictEqual(called, false);
    assert.strictEqual(resp.frameType, FRAME_RESPONSE);
    assert.strictEqual(BigInt(resp.requestId), 42n);
    const parsed = wire.parseResponse(resp.body);
    assert.strictEqual(parsed.errorCode, 'SERIALIZE');
    assert.match(parsed.errorMessage, /HESSIAN2/);
  } finally {
    sock.destroy();
    srv.stop();
  }
});
