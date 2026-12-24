'use strict';

// 跨语言 RPC 错误码定义。
// 错误码在线路层 RpcResponseWire.errorCode 以大写下划线字符串传输，
// 四语言（Java/Go/Python/Node）必须保持一致。Java RpcErrorCode enum 为权威来源，
// 本表与之逐字对齐。新增码须同时改四端 + docs/error-codes.md 黄金清单。

const TIMEOUT = 'TIMEOUT';
const NO_PROVIDER = 'NO_PROVIDER';
const SERIALIZE = 'SERIALIZE';
const NETWORK = 'NETWORK';
const LIMIT = 'LIMIT';
const CIRCUIT = 'CIRCUIT';
const BAD_REQUEST = 'BAD_REQUEST';
const UNAUTHORIZED = 'UNAUTHORIZED';
const FORBIDDEN = 'FORBIDDEN';
const UNKNOWN = 'UNKNOWN';

const ALL = [
  TIMEOUT, NO_PROVIDER, SERIALIZE, NETWORK, LIMIT, CIRCUIT, BAD_REQUEST,
  UNAUTHORIZED, FORBIDDEN, UNKNOWN,
];

const VALID = new Set(ALL);

function isValid(code) {
  return VALID.has(code);
}

function normalize(code) {
  return isValid(code) ? code : UNKNOWN;
}

module.exports = {
  TIMEOUT, NO_PROVIDER, SERIALIZE, NETWORK, LIMIT, CIRCUIT, BAD_REQUEST,
  UNAUTHORIZED, FORBIDDEN, UNKNOWN,
  ALL, isValid, normalize,
};
