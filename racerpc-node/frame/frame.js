'use strict';

// Frame codec：与 Java DefaultFrameCodec / Go frame / Python frame 逐字节一致。
//
// 布局（大端，34B 头）：
//   magic(4) | version(1) | frameType(1) | serializeType(1) | compressType(1)
//   | consistencyLevel(1) | reserved(1) | streamId(4) | requestId(8)
//   | sequence(4) | bodyLength(4) | attachLength(4)
//   | body | attachments
// magic = 0x52414345 (ASCII "RACE")。

const MAGIC = 0x52414345;
const VERSION = 1;
const HEADER_LENGTH = 34;

// 帧长度上限，与 Java ProtocolConstants 保持一致。
// bodyLength / attachLength 来自对端，属于不可信输入：超限必须在解析完头部后立刻拒绝并关闭连接，
// 否则对端声明一个超大长度再持续发送数据，就能把读缓冲撑到内存耗尽。
const MAX_BODY_LENGTH = 10 * 1024 * 1024;
const MAX_ATTACH_LENGTH = 64 * 1024;
const MAX_FRAME_LENGTH = HEADER_LENGTH + MAX_BODY_LENGTH + MAX_ATTACH_LENGTH;

const FRAME_REQUEST = 1;
const FRAME_RESPONSE = 2;
const FRAME_STREAM_OPEN = 3;
const FRAME_STREAM_DATA = 4;
const FRAME_STREAM_CLOSE = 5;
const FRAME_STREAM_RST = 6;
const FRAME_HEARTBEAT_PING = 7;
const FRAME_HEARTBEAT_PONG = 8;

// 序列化算法，与 Java SerializeType / Go frame.SerializeType 一致。
const SERIALIZE_PROTOBUF = 1;
const SERIALIZE_HESSIAN2 = 2;
const SERIALIZE_JSON = 3;

// 压缩算法。v1 只定义 NONE：Java 侧 GZIP/SNAPPY 只有占位枚举，四端都没有实现
// 压缩与解压，收到非 NONE 必须在解码期拒绝，否则接收方会把压缩字节当明文反序列化。
const COMPRESS_NONE = 0;

const CONSISTENCY_AP = 1;

// 与 Java/Go/Python 三端 golden hex 同常量
const GOLDEN_HEX =
  '52414345010101000100000012341122334455667788000000070000000a0000001468656c6c6f2d626f6479000100077472616365496400000005742d303031';

class Frame {
  constructor(opts = {}) {
    this.version = opts.version || VERSION;
    this.frameType = opts.frameType || FRAME_REQUEST;
    this.serializeType = opts.serializeType || SERIALIZE_PROTOBUF;
    this.compressType = opts.compressType || 0;
    this.consistencyLevel = opts.consistencyLevel || CONSISTENCY_AP;
    this.streamId = opts.streamId || 0;
    // requestId 内部统一 BigInt，避免 2^53 以上精度损失
    this.requestId = opts.requestId !== undefined ? toBigInt(opts.requestId) : 0n;
    this.sequence = opts.sequence || 0;
    this.body = opts.body || Buffer.alloc(0);
    this.attachments = opts.attachments || {};
  }
}

function encode(frame) {
  const body = Buffer.isBuffer(frame.body) ? frame.body : Buffer.from(frame.body);
  const attachBytes = encodeAttachments(frame.attachments);
  const header = Buffer.alloc(HEADER_LENGTH);
  let off = 0;
  header.writeUInt32BE(MAGIC, off); off += 4;
  header.writeUInt8(frame.version || VERSION, off); off += 1;
  header.writeUInt8(frame.frameType, off); off += 1;
  header.writeUInt8(frame.serializeType, off); off += 1;
  header.writeUInt8(frame.compressType || 0, off); off += 1;
  header.writeUInt8(frame.consistencyLevel, off); off += 1;
  header.writeUInt8(0, off); off += 1; // reserved
  header.writeUInt32BE(frame.streamId & 0xFFFFFFFF, off); off += 4;
  // requestId 8B：高32 + 低32，内部统一用 BigInt 处理避免精度损失
  const reqId = toBigInt(frame.requestId) & 0xFFFFFFFFFFFFFFFFn;
  header.writeUInt32BE(Number(reqId >> 32n), off); off += 4;
  header.writeUInt32BE(Number(reqId & 0xFFFFFFFFn), off); off += 4;
  header.writeInt32BE(frame.sequence & 0xFFFFFFFF, off); off += 4;
  header.writeUInt32BE(body.length, off); off += 4;
  header.writeUInt32BE(attachBytes.length, off); off += 4;
  return Buffer.concat([header, body, attachBytes]);
}

class ShortReadError extends Error {
  constructor() { super('short read'); this.name = 'ShortReadError'; }
}
class MagicMismatchError extends Error {
  constructor(got) { super('magic mismatch'); this.name = 'MagicMismatchError'; this.got = got; }
}
class FrameTooLargeError extends Error {
  constructor(field, length, max) {
    super(field + ' ' + length + ' exceeds limit ' + max);
    this.name = 'FrameTooLargeError';
    this.field = field;
    this.length = length;
    this.max = max;
  }
}
class UnsupportedHeaderError extends Error {
  constructor(field, value) {
    super('unsupported ' + field + ' ' + value);
    this.name = 'UnsupportedHeaderError';
    this.field = field;
    this.value = value;
  }
}

// 从 buf 解码一个完整帧。返回 {frame, consumed}。
// 半包抛 ShortReadError；magic 不匹配抛 MagicMismatchError；头部声明长度超限抛 FrameTooLargeError；
// 版本或压缩算法不受支持抛 UnsupportedHeaderError。
function decode(buf) {
  if (!(buf.length >= HEADER_LENGTH)) throw new ShortReadError();
  const magic = buf.readUInt32BE(0);
  if (magic !== MAGIC) throw new MagicMismatchError(magic);
  let off = 4;
  const version = buf.readUInt8(off); off += 1;
  if (version !== VERSION) throw new UnsupportedHeaderError('version', version);
  const frameType = buf.readUInt8(off); off += 1;
  const serializeType = buf.readUInt8(off); off += 1;
  const compressType = buf.readUInt8(off); off += 1;
  if (compressType !== COMPRESS_NONE) throw new UnsupportedHeaderError('compressType', compressType);
  const consistencyLevel = buf.readUInt8(off); off += 1;
  off += 1; // reserved
  const streamId = buf.readUInt32BE(off); off += 4;
  const reqIdHigh = buf.readUInt32BE(off); off += 4;
  const reqIdLow = buf.readUInt32BE(off); off += 4;
  const requestId = BigInt(reqIdHigh) * 0x100000000n + BigInt(reqIdLow);
  const sequence = buf.readInt32BE(off); off += 4;
  const bodyLen = buf.readUInt32BE(off); off += 4;
  const attachLen = buf.readUInt32BE(off); off += 4;
  if (bodyLen > MAX_BODY_LENGTH) {
    throw new FrameTooLargeError('bodyLength', bodyLen, MAX_BODY_LENGTH);
  }
  if (attachLen > MAX_ATTACH_LENGTH) {
    throw new FrameTooLargeError('attachLength', attachLen, MAX_ATTACH_LENGTH);
  }
  const total = HEADER_LENGTH + bodyLen + attachLen;
  if (buf.length < total) throw new ShortReadError();
  const body = buf.subarray(HEADER_LENGTH, HEADER_LENGTH + bodyLen);
  const attachBytes = buf.subarray(HEADER_LENGTH + bodyLen, total);
  const frame = new Frame({
    version, frameType, serializeType, compressType, consistencyLevel,
    streamId, requestId, sequence,
    body: Buffer.from(body),
    attachments: decodeAttachments(attachBytes),
  });
  return { frame, consumed: total };
}

function toBigInt(v) {
  if (typeof v === 'bigint') return v;
  if (typeof v === 'number') return BigInt(v);
  if (typeof v === 'string') return v.startsWith('0x') ? BigInt(v) : BigInt(v);
  return BigInt(0);
}

function encodeAttachments(m) {
  const keys = Object.keys(m || {});
  if (keys.length === 0) return Buffer.alloc(0);
  const parts = [Buffer.alloc(2)];
  parts[0].writeUInt16BE(keys.length, 0);
  for (const k of keys) {
    const kb = Buffer.from(k, 'utf8');
    const vb = Buffer.from(String(m[k] || ''), 'utf8');
    const klen = Buffer.alloc(2);
    klen.writeUInt16BE(kb.length, 0);
    const vlen = Buffer.alloc(4);
    vlen.writeUInt32BE(vb.length, 0);
    parts.push(klen, kb, vlen, vb);
  }
  return Buffer.concat(parts);
}

function decodeAttachments(b) {
  const m = {};
  if (!b || b.length < 2) return m;
  const count = b.readUInt16BE(0);
  let off = 2;
  for (let i = 0; i < count; i++) {
    if (off + 2 > b.length) break;
    const klen = b.readUInt16BE(off); off += 2;
    const k = b.subarray(off, off + klen).toString('utf8'); off += klen;
    if (off + 4 > b.length) break;
    const vlen = b.readUInt32BE(off); off += 4;
    const v = b.subarray(off, off + vlen).toString('utf8'); off += vlen;
    m[k] = v;
  }
  return m;
}

module.exports = {
  MAGIC, VERSION, HEADER_LENGTH,
  MAX_BODY_LENGTH, MAX_ATTACH_LENGTH, MAX_FRAME_LENGTH,
  FRAME_REQUEST, FRAME_RESPONSE,
  FRAME_HEARTBEAT_PING, FRAME_HEARTBEAT_PONG,
  FRAME_STREAM_OPEN, FRAME_STREAM_DATA, FRAME_STREAM_CLOSE, FRAME_STREAM_RST,
  SERIALIZE_PROTOBUF, SERIALIZE_HESSIAN2, SERIALIZE_JSON, COMPRESS_NONE, CONSISTENCY_AP,
  GOLDEN_HEX,
  Frame, encode, decode,
  ShortReadError, MagicMismatchError, FrameTooLargeError, UnsupportedHeaderError,
  encodeAttachments, decodeAttachments,
};
