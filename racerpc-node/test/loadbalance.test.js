'use strict';

const { test } = require('node:test');
const assert = require('node:assert');
const path = require('node:path');
const protobuf = require('protobufjs');

const {
  LOAD_BALANCE_RANDOM,
  LOAD_BALANCE_LEAST_ACTIVE,
  LOAD_BALANCE_CONSISTENT_HASH,
  Endpoint,
  Invocation,
  newLoadBalancer,
} = require('../loadbalance/loadbalance.js');
const { InstanceInfo } = require('../registry/registry.js');

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');

function endpoint(port, weight = 1) {
  return new Endpoint(new InstanceInfo({ host: '127.0.0.1', port, weight }), null);
}

test('weighted random skips zero weight when a positive weight exists', () => {
  const endpoints = [endpoint(1, 0), endpoint(2, 1)];
  const balancer = newLoadBalancer(LOAD_BALANCE_RANDOM);
  for (let i = 0; i < 200; i++) {
    assert.strictEqual(balancer.selectIndex(endpoints, new Invocation('svc', 'echo', [])), 1);
  }
});

test('weighted random approximates weights', () => {
  const endpoints = [endpoint(1, 1), endpoint(2, 3)];
  const balancer = newLoadBalancer(LOAD_BALANCE_RANDOM);
  let first = 0;
  const samples = 4000;
  for (let i = 0; i < samples; i++) {
    if (balancer.selectIndex(endpoints, new Invocation('svc', 'echo', [])) === 0) first++;
  }
  assert.ok(first / samples > 0.20 && first / samples < 0.30, 'share=' + first / samples);
});

test('least active prefers the idle instance', () => {
  const endpoints = [endpoint(1), endpoint(2), endpoint(3)];
  const balancer = newLoadBalancer(LOAD_BALANCE_LEAST_ACTIVE);
  const invocation = new Invocation('svc', 'query', []);
  balancer.onCallStart(endpoints[0], invocation);
  balancer.onCallStart(endpoints[0], invocation);
  balancer.onCallStart(endpoints[1], invocation);
  assert.strictEqual(balancer.selectIndex(endpoints, invocation), 2);
  balancer.onCallEnd(endpoints[0], invocation);
  balancer.onCallEnd(endpoints[0], invocation);
  balancer.onCallEnd(endpoints[1], invocation);
  assert.ok(balancer.selectIndex(endpoints, invocation) >= 0);
});

test('consistent hash is stable across instance order', () => {
  const endpoints = [endpoint(1), endpoint(2), endpoint(3)];
  const balancer = newLoadBalancer(LOAD_BALANCE_CONSISTENT_HASH);
  const invocation = new Invocation('svc', 'query', [EchoReq.create({ message: 'tenant-42' })]);
  const first = balancer.selectIndex(endpoints, invocation);
  for (let i = 0; i < 20; i++) {
    assert.strictEqual(balancer.selectIndex(endpoints, invocation), first);
  }
  assert.strictEqual(balancer.selectIndex(endpoints.slice().reverse(), invocation), 2 - first);
});
