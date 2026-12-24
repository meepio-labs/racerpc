'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const crypto = require('node:crypto');
const path = require('node:path');
const zlib = require('node:zlib');
const protobuf = require('protobufjs');

const {
  Frame, encode, decode, HEADER_LENGTH, MAX_BODY_LENGTH,
  COMPRESS_NONE, COMPRESS_GZIP, COMPRESS_SNAPPY,
  UnsupportedHeaderError, FrameTooLargeError,
} = require('../frame/frame.js');
const { Server, recvAsync } = require('../server/server.js');
const { Client } = require('../client/client.js');

const SERVICE_KEY = 'default/demo.EchoService:1.0.0';
const FIXTURE_PLAIN = 'RACE-gzip-fixture:'.repeat(16);
const FIXTURE_HEX =
  '1f8b08000000000002ff0b727476d54dafca2cd04dcbac28292d4ab50a1a1541120100b00b76a420010000';

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function fixtureFrame() {
  const payload = Buffer.from(FIXTURE_HEX, 'hex');
  const hdr = Buffer.alloc(HEADER_LENGTH);
  hdr.writeUInt32BE(0x52414345, 0);
  hdr.writeUInt8(1, 4);
  hdr.writeUInt8(1, 5);
  hdr.writeUInt8(1, 6);
  hdr.writeUInt8(COMPRESS_GZIP, 7);
  hdr.writeUInt8(1, 8);
  hdr.writeUInt32BE(1, 10);
  hdr.writeUInt32BE(9, 26);
  const bodyLen = Buffer.alloc(4);
  bodyLen.writeUInt32BE(payload.length, 0);
  bodyLen.copy(hdr, 22 + 4);
  return Buffer.concat([hdr, payload]);
}

test('node decodes cross-language gzip fixture', () => {
  const { frame, consumed } = decode(fixtureFrame());
  assert.strictEqual(consumed, HEADER_LENGTH + Buffer.from(FIXTURE_HEX, 'hex').length);
  assert.strictEqual(frame.body.toString('utf8'), FIXTURE_PLAIN);
  assert.strictEqual(frame.compressType, COMPRESS_GZIP);
});

test('node gzip encode round trip', () => {
  const body = Buffer.from('compress-me-'.repeat(600));
  const buf = encode(new Frame({ body }), COMPRESS_GZIP, 1);
  assert.strictEqual(buf[7], COMPRESS_GZIP);
  assert.ok(buf.readUInt32BE(26) < body.length);
  assert.deepStrictEqual(decode(buf).frame.body, body);
});

test('node small body stays plain', () => {
  const buf = encode(new Frame({ body: Buffer.from('tiny') }), COMPRESS_GZIP);
  assert.strictEqual(buf[7], COMPRESS_NONE);
  assert.strictEqual(decode(buf).frame.body.toString('utf8'), 'tiny');
});

test('node zero threshold allows small compressible body', () => {
  const buf = encode(new Frame({ body: Buffer.from('a'.repeat(64)) }), COMPRESS_GZIP, 0);
  assert.strictEqual(buf[7], COMPRESS_GZIP);
});

test('node negative threshold uses default', () => {
  const buf = encode(new Frame({ body: Buffer.from('tiny') }), COMPRESS_GZIP, -1);
  assert.strictEqual(buf[7], COMPRESS_NONE);
});

test('node incompressible body falls back to plain', () => {
  const body = crypto.randomBytes(512);
  const buf = encode(new Frame({ body }), COMPRESS_GZIP, 1);
  assert.strictEqual(buf[7], COMPRESS_NONE);
  assert.deepStrictEqual(decode(buf).frame.body, body);
});

test('node rejects SNAPPY on encode and decode', () => {
  assert.throws(() => encode(new Frame({ body: Buffer.from('x'), compressType: COMPRESS_SNAPPY })),
    UnsupportedHeaderError);
  const buf = encode(new Frame({ body: Buffer.from('x') }));
  buf[7] = COMPRESS_SNAPPY;
  assert.throws(() => decode(buf), UnsupportedHeaderError);
});

test('node bounds decompressed body size', () => {
  const bomb = zlib.gzipSync(Buffer.alloc(MAX_BODY_LENGTH + 1024));
  const hdr = Buffer.alloc(HEADER_LENGTH);
  hdr.writeUInt32BE(0x52414345, 0);
  hdr.writeUInt8(1, 4);
  hdr.writeUInt8(1, 5);
  hdr.writeUInt8(1, 6);
  hdr.writeUInt8(COMPRESS_GZIP, 7);
  hdr.writeUInt8(1, 8);
  hdr.writeUInt32BE(bomb.length, 26);
  assert.throws(() => decode(Buffer.concat([hdr, bomb])), FrameTooLargeError);
});

test('node rejects empty body marked as gzip', () => {
  const hdr = Buffer.alloc(HEADER_LENGTH);
  hdr.writeUInt32BE(0x52414345, 0);
  hdr.writeUInt8(1, 4);
  hdr.writeUInt8(1, 5);
  hdr.writeUInt8(1, 6);
  hdr.writeUInt8(COMPRESS_GZIP, 7);
  hdr.writeUInt8(1, 8);
  assert.throws(() => decode(hdr));
});

test('node gzip unary self loop', async () => {
  const srv = new Server({ compress: 'gzip', compressMinBytes: 1 });
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes) => {
    const req = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: req.message, from: 'node-gzip-server' });
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], { compress: 'gzip', compressMinBytes: 1 });
    try {
      const message = 'gzip-node-'.repeat(400);
      const resp = await c.call(SERVICE_KEY, 'echo',
        [EchoReq.create({ message })], EchoResp);
      assert.strictEqual(resp.message, message);
      assert.strictEqual(resp.from, 'node-gzip-server');
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }
});

test('node gzip bidi stream uses compression on every data frame', async () => {
  const srv = new Server({ compress: 'gzip', compressMinBytes: 1 });
  srv.registerBidiStream(SERVICE_KEY, 'bidiEcho', {
    newMsg: () => EchoReq.create(),
    handle: async (recv, sender) => {
      while (true) {
        const msg = await recvAsync(recv);
        if (msg === null) break;
        sender.send(EchoResp.create({ message: msg.message, from: 'bidi-gzip' }));
      }
      sender.close();
    },
  });
  await srv.start({ host: '127.0.0.1', port: 0 });
  try {
    const addr = srv.actualAddr();
    const c = new Client([addr.host, addr.port], { compress: 'gzip', compressMinBytes: 1 });
    try {
      const bs = await c.invokeBidiStream(SERVICE_KEY, 'bidiEcho', [], () => EchoResp.create());
      const message = 'gzip-bidi-'.repeat(300);
      bs.send(EchoReq.create({ message }));
      const resp = await bs.recv();
      assert.strictEqual(resp.message, message);
      assert.strictEqual(resp.from, 'bidi-gzip');
      bs.closeSend();
      assert.strictEqual(await bs.recv(), null);
    } finally {
      c.close();
    }
  } finally {
    srv.stop();
  }
});
