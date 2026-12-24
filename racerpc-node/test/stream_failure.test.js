'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const { EventEmitter } = require('node:events');
const protobuf = require('protobufjs');

const { Server, StreamBufferFullError } = require('../server/server.js');
const { Client, BidiStream } = require('../client/client.js');
const {
  decode, encode, FRAME_STREAM_DATA, FRAME_STREAM_RST, MAX_BODY_LENGTH,
} = require('../frame/frame.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

class FakeSocket extends EventEmitter {
  constructor(bufferedBytes) {
    super();
    this.writableLength = bufferedBytes;
    this.writableNeedDrain = bufferedBytes > 0;
    this.destroyed = false;
    this.written = [];
  }

  write(buf) {
    this.written.push(buf);
    return false;
  }
}

function sentFrames(sock) {
  return sock.written.map((buf) => decode(buf).frame);
}

// 服务端流式响应超过 10 MiB：客户端必须收到 RST，不能把截断数据当正常结束，
// 且同一条连接上的后续调用仍可用。
test('node server stream encode failure resets stream and keeps connection', async () => {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes) => {
    const req = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: req.message, from: 'node' });
  });
  srv.registerStream(SERVICE_KEY, 'huge', async (paramTypes, paramBytes, sender) => {
    sender.send(EchoResp.create({ message: 'x'.repeat(MAX_BODY_LENGTH + 1) }));
    sender.close(); // 首次失败后必须被拦掉，不能补发正常 CLOSE
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    try {
      const bs = await c.invokeBidiStream(
        SERVICE_KEY, 'huge', [EchoReq.create({ message: 'go' })], () => EchoResp.create());
      await assert.rejects(bs.recv(), (e) => /exceeds limit/.test(e.message));
      const resp = await c.call(SERVICE_KEY, 'echo',
        [EchoReq.create({ message: 'after' })], EchoResp, { timeoutMs: 2000 });
      assert.strictEqual(resp.message, 'after');
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }
});

// 业务异常消息超过 64 KiB 附件上限：客户端收到固定短消息的 RST，而不是一直挂起。
test('node stream reset caps oversized error message', async () => {
  const srv = new Server();
  srv.registerStream(SERVICE_KEY, 'boom', async () => {
    throw new Error('y'.repeat(100 * 1024));
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port]);
    try {
      const bs = await c.invokeBidiStream(
        SERVICE_KEY, 'boom', [EchoReq.create({ message: 'go' })], () => EchoResp.create());
      await assert.rejects(bs.recv(),
        (e) => /error message exceeds RACE attachment limit/.test(e.message));
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }
});

// 生产者完全忽略 write() 返回值：超过缓冲上限时立即失败，回 RST 并停止后续写入。
test('node stream sender fails fast when buffered bytes exceed limit', () => {
  const srv = new Server();
  srv.setStreamBufferedBytesLimit(1024);
  const sock = new FakeSocket(4096);
  const sender = srv._makeSender(sock, { streamId: 7, requestId: 9n });

  assert.throws(() => sender.send(EchoResp.create({ message: 'x' })), StreamBufferFullError);
  const frames = sentFrames(sock);
  assert.strictEqual(frames.length, 2);
  assert.strictEqual(frames[0].frameType, FRAME_STREAM_DATA);
  assert.strictEqual(frames[1].frameType, FRAME_STREAM_RST);
  assert.strictEqual(frames[1].attachments.errorCode, 'LIMIT');
  assert.match(frames[1].attachments.error, /stream send buffer full/);

  assert.throws(() => sender.send(EchoResp.create({ message: 'x' })), /already terminated/);
  sender.close();
  assert.strictEqual(sock.written.length, 2);
});

// sendAsync 在 write() 返回 false 时等 drain，避免快速生产者无界堆积。
test('node stream sender sendAsync waits for drain', async () => {
  const srv = new Server();
  srv.setStreamBufferedBytesLimit(0);
  const sock = new FakeSocket(128);
  const sender = srv._makeSender(sock, { streamId: 1, requestId: 2n });

  let settled = false;
  const pending = sender.sendAsync(EchoResp.create({ message: 'x' })).then(() => {
    settled = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.strictEqual(settled, false);
  assert.strictEqual(sock.written.length, 1);

  sock.writableLength = 0;
  sock.writableNeedDrain = false;
  sock.emit('drain');
  await pending;
  assert.strictEqual(settled, true);
});

// 客户端 bidi send 同样暴露背压信号，sendAsync 可等待 drain。
test('node bidi sendAsync waits for drain', async () => {
  const sock = new FakeSocket(256);
  const client = {
    _sock: sock,
    _encode: (frame) => encode(frame),
    _streams: new Map(),
  };
  const bs = new BidiStream(client, 3, 4n, {});

  assert.strictEqual(bs.send(EchoReq.create({ message: 'x' })), false);
  let settled = false;
  const pending = bs.sendAsync(EchoReq.create({ message: 'y' })).then(() => {
    settled = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.strictEqual(settled, false);

  sock.writableLength = 0;
  sock.writableNeedDrain = false;
  sock.emit('drain');
  await pending;
  assert.strictEqual(settled, true);
});

// 客户端取消后，阻塞在 drain 的 Provider 生产者必须被唤醒，不能一直占着 inflight。
test('node stream sender drains reject on cancel', async () => {
  const srv = new Server();
  srv.setStreamBufferedBytesLimit(0);
  const sock = new FakeSocket(128);
  const sender = srv._makeSender(sock, { streamId: 5, requestId: 6n });

  const pending = sender.sendAsync(EchoResp.create({ message: 'x' }));
  await new Promise((resolve) => setImmediate(resolve));
  sender.cancel();
  await assert.rejects(pending, (e) => e.name === 'StreamCancelledError');
});

test('node bidi drains reject when stream closes', async () => {
  const sock = new FakeSocket(256);
  const client = {
    _sock: sock,
    _encode: (frame) => encode(frame),
    _streams: new Map(),
  };
  const bs = new BidiStream(client, 8, 9n, {});

  const pending = bs.sendAsync(EchoReq.create({ message: 'x' }));
  await new Promise((resolve) => setImmediate(resolve));
  bs.close();
  await assert.rejects(pending, /stream closed/);
});

test('node stream senders reject drain after termination', async () => {
  const srv = new Server();
  const sock = new FakeSocket(128);
  const sender = srv._makeSender(sock, { streamId: 11, requestId: 12n });
  sender.cancel();
  await assert.rejects(sender.drain(), (e) => e.name === 'StreamCancelledError');

  const client = {
    _sock: sock,
    _encode: (frame) => encode(frame),
    _streams: new Map(),
  };
  const bs = new BidiStream(client, 13, 14n, {});
  bs.close();
  assert.throws(() => bs.send(EchoReq.create({ message: 'late' })), /send side closed/);
  await assert.rejects(bs.drain(), /stream closed/);
});
