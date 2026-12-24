'use strict';

const { test } = require('node:test');
const assert = require('node:assert');

const {
  Frame, encode, decode, HEADER_LENGTH, GOLDEN_HEX,
  FRAME_REQUEST, FRAME_RESPONSE, CONSISTENCY_AP,
  MAX_BODY_LENGTH, MAX_ATTACH_LENGTH,
  VERSION, COMPRESS_NONE, COMPRESS_GZIP, COMPRESS_SNAPPY,
  ShortReadError, MagicMismatchError, FrameTooLargeError, UnsupportedHeaderError,
} = require('../frame/frame.js');

// 构造与 Java/Go/Python 三端 golden 同源的帧：
// body="hello-body"(10B)，单 attachment traceId=t-001
// streamId=0x1234, requestId=0x1122334455667788, sequence=7
function buildGoldenFrame() {
  const body = Buffer.from('hello-body', 'utf8'); // 10
  return new Frame({
    frameType: FRAME_REQUEST,
    serializeType: 1,
    consistencyLevel: CONSISTENCY_AP,
    streamId: 0x1234,
    requestId: '0x1122334455667788',
    sequence: 7,
    body,
    attachments: { traceId: 't-001' },
  });
}

test('golden hex matches Java/Go/Python', () => {
  const f = buildGoldenFrame();
  const hex = encode(f).toString('hex');
  assert.strictEqual(hex, GOLDEN_HEX);
});

test('golden round trip', () => {
  const f = buildGoldenFrame();
  const buf = encode(f);
  const { frame, consumed } = decode(buf);
  assert.strictEqual(consumed, buf.length);
  assert.strictEqual(frame.frameType, FRAME_REQUEST);
  assert.strictEqual(frame.streamId, 0x1234);
  assert.strictEqual(BigInt(frame.requestId), 0x1122334455667788n);
  assert.strictEqual(frame.sequence, 7);
  assert.strictEqual(frame.body.toString('utf8'), 'hello-body');
  assert.strictEqual(frame.attachments.traceId, 't-001');
});

test('encode decode round trip multi attachments', () => {
  const f = new Frame({
    frameType: FRAME_RESPONSE,
    streamId: 1,
    requestId: 42,
    sequence: 0,
    body: Buffer.from([1, 2, 3]),
    attachments: { a: '1', b: '22' },
  });
  const buf = encode(f);
  const { frame } = decode(buf);
  assert.strictEqual(frame.frameType, FRAME_RESPONSE);
  assert.strictEqual(BigInt(frame.requestId), 42n);
  assert.deepStrictEqual([...frame.body], [1, 2, 3]);
  assert.strictEqual(frame.attachments.a, '1');
  assert.strictEqual(frame.attachments.b, '22');
});

test('short read when less than header', () => {
  assert.throws(() => decode(Buffer.alloc(HEADER_LENGTH - 1)), ShortReadError);
});

test('short read when body incomplete', () => {
  const f = new Frame({ body: Buffer.alloc(10) });
  const buf = encode(f);
  assert.throws(() => decode(buf.subarray(0, buf.length - 1)), ShortReadError);
});

test('magic mismatch', () => {
  const bad = Buffer.alloc(HEADER_LENGTH + 6);
  bad.writeUInt32BE(0xDEADBEEF, 0);
  assert.throws(() => decode(bad), MagicMismatchError);
});

// 头部声明超限长度时必须在解析到头部就失败，不能等 payload 收齐再判，
// 否则对端只要持续发送字节就能把读缓冲撑爆。
function oversizedHeader(bodyLen, attachLen) {
  const hdr = Buffer.alloc(HEADER_LENGTH);
  hdr.writeUInt32BE(0x52414345, 0);
  hdr.writeUInt8(1, 4);
  hdr.writeUInt8(FRAME_REQUEST, 5);
  hdr.writeUInt8(1, 6);
  hdr.writeUInt8(CONSISTENCY_AP, 8);
  hdr.writeUInt32BE(bodyLen, 26);
  hdr.writeUInt32BE(attachLen, 30);
  return hdr;
}

test('decode rejects body over limit', () => {
  assert.throws(() => decode(oversizedHeader(MAX_BODY_LENGTH + 1, 0)),
    (e) => e instanceof FrameTooLargeError && e.field === 'bodyLength');
});

test('decode rejects attachments over limit', () => {
  assert.throws(() => decode(oversizedHeader(0, MAX_ATTACH_LENGTH + 1)),
    (e) => e instanceof FrameTooLargeError && e.field === 'attachLength');
});

test('decode accepts body exactly at limit', () => {
  const buf = encode(new Frame({ body: Buffer.alloc(MAX_BODY_LENGTH) }));
  const { frame, consumed } = decode(buf);
  assert.strictEqual(consumed, buf.length);
  assert.strictEqual(frame.body.length, MAX_BODY_LENGTH);
});

test('decode rejects unsupported version', () => {
  const buf = Buffer.from(encode(new Frame({ body: Buffer.from('hello') })));
  buf[4] = VERSION + 1;
  assert.throws(() => decode(buf),
    (e) => e instanceof UnsupportedHeaderError && e.field === 'version');
});

test('decode rejects reserved SNAPPY compression', () => {
  const buf = Buffer.from(encode(new Frame({ body: Buffer.from('hello') })));
  buf[7] = COMPRESS_SNAPPY;
  assert.throws(() => decode(buf),
    (e) => e instanceof UnsupportedHeaderError && e.field === 'compressType');
});

test('decode accepts GZIP compression', () => {
  const body = Buffer.from('gzip-frame-'.repeat(300));
  const buf = encode(new Frame({ body }), COMPRESS_GZIP, 1);
  assert.strictEqual(buf[7], COMPRESS_GZIP);
  assert.deepStrictEqual(decode(buf).frame.body, body);
});

test('decode accepts compress NONE', () => {
  const buf = encode(new Frame({ body: Buffer.from('hello'), compressType: COMPRESS_NONE }));
  assert.strictEqual(decode(buf).frame.body.toString('utf8'), 'hello');
});
