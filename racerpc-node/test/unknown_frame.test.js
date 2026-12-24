'use strict';

// 协议向前兼容：未知帧类型跳过即可，同一连接上的正常请求/响应不受影响。
const { test } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const path = require('node:path');
const protobuf = require('protobufjs');
const { once } = require('node:events');

const { Client } = require('../client/client');
const { Server } = require('../server/server');
const wire = require('../wire/wire');
const { Frame, encode, decode, ShortReadError, FRAME_REQUEST, FRAME_RESPONSE } = require('../frame/frame');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

test('client skips unknown frame type and still matches the response', { timeout: 4000 }, async t => {
  const server = net.createServer(sock => {
    let buf = Buffer.alloc(0);
    sock.on('data', chunk => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length) {
        let result;
        try { result = decode(buf); } catch (e) {
          if (e instanceof ShortReadError) return;
          throw e;
        }
        buf = buf.subarray(result.consumed);
        const f = result.frame;
        if (f.frameType !== FRAME_REQUEST) continue;
        // 先发一帧当前版本不认识的类型，再发正常响应。
        sock.write(encode(new Frame({ frameType: 99, requestId: 1, body: Buffer.from([1, 2, 3]) })));
        sock.write(encode(new Frame({ frameType: FRAME_RESPONSE, requestId: f.requestId })));
      }
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const c = new Client(['127.0.0.1', server.address().port]);
  t.after(() => { c.close(); server.close(); });

  const resp = await c.call(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })], EchoResp);
  assert.equal(resp, null);
});

test('server skips unknown frame type and still answers the request', { timeout: 4000 }, async t => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async () => EchoResp.create({ message: 'ok', from: 'node-server' }));
  await srv.start({ host: '127.0.0.1', port: 0 });
  const addr = srv.actualAddr();
  const sock = net.createConnection(addr.port, addr.host);
  await once(sock, 'connect');
  t.after(() => { sock.destroy(); srv.stop(); });

  sock.write(encode(new Frame({ frameType: 99, requestId: 1 })));
  const body = wire.buildRequest(SERVICE_KEY, 'echo', [EchoReq.create({ message: 'hi' })]);
  sock.write(encode(new Frame({
    frameType: FRAME_REQUEST, requestId: 7, body,
    attachments: { serviceKey: SERVICE_KEY, methodName: 'echo' },
  })));

  let buf = Buffer.alloc(0);
  const response = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timeout waiting for response')), 3000);
    sock.on('data', chunk => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length) {
        let result;
        try { result = decode(buf); } catch (e) {
          if (e instanceof ShortReadError) return;
          clearTimeout(timer);
          reject(e);
          return;
        }
        buf = buf.subarray(result.consumed);
        if (result.frame.frameType === FRAME_RESPONSE) {
          clearTimeout(timer);
          resolve(result.frame);
          return;
        }
      }
    });
    sock.on('error', err => { clearTimeout(timer); reject(err); });
  });
  assert.equal(response.requestId, 7n);
  const parsed = wire.parseResponse(response.body);
  assert.equal(parsed.hasError, false);
  assert.equal(EchoResp.decode(parsed.valueBytes).message, 'ok');
});
