'use strict';

const test = require('node:test');
const assert = require('node:assert');

const errcode = require('../errcode/errcode.js');
const wire = require('../wire/wire.js');

const GOLDEN = [
  'TIMEOUT', 'NO_PROVIDER', 'SERIALIZE', 'NETWORK',
  'LIMIT', 'CIRCUIT', 'BAD_REQUEST', 'UNAUTHORIZED', 'FORBIDDEN', 'UNKNOWN',
];

test('All matches golden list', () => {
  assert.deepStrictEqual(errcode.ALL, GOLDEN);
});

test('no duplicates', () => {
  assert.strictEqual(new Set(errcode.ALL).size, errcode.ALL.length);
});

test('isValid', () => {
  for (const c of errcode.ALL) assert.ok(errcode.isValid(c), c);
  assert.ok(!errcode.isValid('NOT_A_CODE'));
  assert.ok(!errcode.isValid(''));
});

test('normalize fallback', () => {
  assert.strictEqual(errcode.normalize('BOGUS'), errcode.UNKNOWN);
  assert.strictEqual(errcode.normalize(''), errcode.UNKNOWN);
  for (const c of errcode.ALL) assert.strictEqual(errcode.normalize(c), c);
});

test('buildErrorResponse unknown code falls back to UNKNOWN', () => {
  const body = wire.buildErrorResponse('BOGUS_CODE', 'msg');
  const parsed = wire.parseResponse(body);
  assert.ok(parsed.hasError);
  assert.strictEqual(parsed.errorCode, errcode.UNKNOWN);
});

test('buildErrorResponse valid code passthrough', () => {
  for (const c of errcode.ALL) {
    const parsed = wire.parseResponse(wire.buildErrorResponse(c, 'm'));
    assert.strictEqual(parsed.errorCode, c);
  }
});
