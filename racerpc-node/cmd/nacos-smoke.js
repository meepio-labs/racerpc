#!/usr/bin/env node
'use strict';

// 真实 Nacos 跨语言验收使用的 Node runner。
// 配置全部从环境变量读取，避免把账号密码放进子进程命令行。

const {
  AP, CP, InstanceInfo, RegisterOptions, StaticRegistry, NacosRegistry,
} = require('../registry/registry.js');

function envOr(key, fallback) {
  const value = String(process.env[key] || '').trim();
  return value || fallback;
}

function registryConfig() {
  return {
    serverAddr: process.env.RACERPC_NACOS_ADDR || '',
    namespace: process.env.RACERPC_NACOS_NAMESPACE || '',
    group: envOr('RACERPC_NACOS_GROUP', 'DEFAULT_GROUP'),
    cluster: envOr('RACERPC_NACOS_CLUSTER', 'DEFAULT'),
    username: process.env.RACERPC_NACOS_USERNAME || '',
    password: process.env.RACERPC_NACOS_PASSWORD || '',
  };
}

function fail(message) {
  process.stderr.write('NACOS_SMOKE_FAILED node: ' + message + '\n');
  process.exit(1);
}

function usage() {
  process.stderr.write(
    'usage: nacos-smoke.js static-check | register-hold <serviceKey> <host> <port> <weight> ' +
    '| discover <serviceKey>\n');
  process.exit(2);
}

async function registerHold(args) {
  if (args.length !== 4) usage();
  const port = Number(args[2]);
  const weight = Number(args[3]);
  if (!Number.isInteger(port) || port <= 0 || port > 65535) fail('invalid port ' + args[2]);
  if (!Number.isFinite(weight) || weight <= 0) fail('invalid weight ' + args[3]);

  const instance = new InstanceInfo({
    serviceKey: args[0],
    host: args[1],
    port,
    weight,
    transportType: envOr('RACERPC_NACOS_TRANSPORT', 'native'),
    metadata: {
      sdk: 'node',
      run: process.env.RACERPC_NACOS_RUN_ID || '',
    },
  });
  const registry = new NacosRegistry(registryConfig());
  try {
    await registry.register(instance, new RegisterOptions(AP, true));
    process.stdout.write('READY node ' + instance.address() + '\n');
    await waitForStdinClose();
    await registry.unregister(instance);
    process.stdout.write('UNREGISTERED node ' + instance.address() + '\n');
  } finally {
    registry.close();
  }
}

async function discover(args) {
  if (args.length !== 1) usage();
  const registry = new NacosRegistry(registryConfig());
  try {
    const instances = await registry.list(args[0]);
    verifyInstances(instances);
    process.stdout.write('DISCOVERY_OK node count=' + instances.length + '\n');
  } finally {
    registry.close();
  }
}

function verifyInstances(instances) {
  const rawCount = String(process.env.RACERPC_NACOS_EXPECT_INSTANCES || '').trim();
  if (rawCount) {
    const expected = Number(rawCount);
    if (!Number.isInteger(expected)) fail('invalid RACERPC_NACOS_EXPECT_INSTANCES ' + rawCount);
    if (instances.length !== expected) {
      fail('instance count ' + instances.length + ', want ' + expected + ': ' + summarize(instances));
    }
  }
  const expectedSdks = new Set(String(process.env.RACERPC_NACOS_EXPECT_SDKS || '')
    .split(',').map((item) => item.trim()).filter(Boolean));
  const runId = process.env.RACERPC_NACOS_RUN_ID || '';
  const seen = new Set();
  for (const instance of instances) {
    if (!(instance.weight > 0)) fail('non-positive weight for ' + instance.address());
    if (!instance.transportType) fail('missing transportType for ' + instance.address());
    const sdk = (instance.metadata && instance.metadata.sdk) || '';
    seen.add(sdk);
    if (runId && (!instance.metadata || instance.metadata.run !== runId)) {
      fail('run id ' + JSON.stringify(instance.metadata && instance.metadata.run) +
        ' for ' + instance.address() + ', want ' + JSON.stringify(runId));
    }
  }
  for (const sdk of expectedSdks) {
    if (!seen.has(sdk)) fail('sdk ' + sdk + ' missing from ' + summarize(instances));
  }
}

function summarize(instances) {
  return '[' + instances.map((item) => item.address() +
    '(sdk=' + ((item.metadata && item.metadata.sdk) || '') +
    ',w=' + item.weight + ',t=' + item.transportType + ')').sort().join(', ') + ']';
}

function staticCheck() {
  const registry = new StaticRegistry();
  try {
    registry.register(new InstanceInfo({
      serviceKey: 'static-check', host: '127.0.0.1', port: 18081, weight: 0.5,
    }));
    registry.register(new InstanceInfo({
      serviceKey: 'static-check', host: '127.0.0.1', port: 18082, weight: 1.5,
    }));
    assertCount(registry.list('static-check'), 2);
    registry.unregister(new InstanceInfo({
      serviceKey: 'static-check', host: '127.0.0.1', port: 18081,
    }));
    assertCount(registry.list('static-check'), 1);
    registry.unregister(new InstanceInfo({
      serviceKey: 'static-check', host: '127.0.0.1', port: 18082,
    }));
    assertCount(registry.list('static-check'), 0);
    process.stdout.write('STATIC_OK node\n');
  } finally {
    registry.close();
  }
}

function assertCount(instances, want) {
  if (instances.length !== want) {
    fail('static registry count ' + instances.length + ', want ' + want);
  }
}

function waitForStdinClose() {
  return new Promise((resolve) => {
    process.stdin.once('end', resolve);
    process.stdin.once('close', resolve);
    process.stdin.resume();
  });
}

async function main() {
  const command = process.argv[2];
  if (command === 'static-check') staticCheck();
  else if (command === 'register-hold') await registerHold(process.argv.slice(3));
  else if (command === 'discover') await discover(process.argv.slice(3));
  else usage();
}

main().catch((error) => fail(error && error.stack ? error.stack : String(error)));
