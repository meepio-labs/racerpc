#!/usr/bin/env node
'use strict';

// Java↔Node 跨语言互通的 Node 侧驱动程序。
//
// 用法：
//   node conformance.js -mode server -port 18894
//     启动 Node provider，就绪后打印 "READY host:port"，阻塞直到被 kill。
//   node conformance.js -mode server -port 0 -registry=zookeeper -zkAddr=127.0.0.1:2181 -basePath=/racerpc-it
//     启动后先注册到 ZooKeeper；Java Consumer 通过同一 basePath 发现并调用。
//   node conformance.js -mode server -port 0 -registry=consul -consulAddr=127.0.0.1:8500 -namespace=racerpc-it
//     启动后先注册到 Consul；Java Consumer 用同一 namespace 参与服务名哈希，发现并调用。
//   node conformance.js -mode client -addr 127.0.0.1:18890 -message hello
//     作为 Node consumer 调用对端 provider，打印 "OK <message>|<from>" 或 "ERR <msg>" 后退出。

const path = require('node:path');
const protobuf = require('protobufjs');

const { Server } = require('../server/server.js');
const { Client } = require('../client/client.js');
const { ZooKeeperRegistry, ConsulRegistry, InstanceInfo } = require('../registry/registry.js');

const SERVICE_KEY = 'default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0';

const root = protobuf.loadSync(path.join(__dirname, '..', 'demo', 'echo.proto'));
const EchoReq = root.lookupType('demo.EchoReq');
const EchoResp = root.lookupType('demo.EchoResp');

function parseArgs(argv) {
  const args = {
    mode: 'server', port: '18894', addr: '', message: 'hi',
    registry: '', zkAddr: '', basePath: '', consulAddr: '', namespace: '',
  };
  for (const a of argv.slice(2)) {
    const m = /^-([A-Za-z]+)=(.*)$/.exec(a);
    if (m) args[m[1]] = m[2];
  }
  return args;
}

async function runServer(port, args) {
  const srv = new Server();
  srv.register(SERVICE_KEY, 'echo', async (paramTypes, paramBytes) => {
    const req = EchoReq.decode(paramBytes[0]);
    return EchoResp.create({ message: req.message, from: 'node-server' });
  });

  let registry = null;
  if (args.registry === 'zookeeper') {
    if (!args.zkAddr) throw new Error('-zkAddr is required when -registry=zookeeper');
    registry = new ZooKeeperRegistry({
      address: args.zkAddr,
      extra: args.basePath ? { basePath: args.basePath } : {},
    });
    await registry.ready();
    srv.publish(registry, new InstanceInfo({ serviceKey: SERVICE_KEY, host: '127.0.0.1', port: 0 }));
  } else if (args.registry === 'consul') {
    if (!args.consulAddr) throw new Error('-consulAddr is required when -registry=consul');
    registry = new ConsulRegistry({
      address: args.consulAddr,
      namespace: args.namespace,
      ttlSeconds: 2,
      pollIntervalMs: 200,
    });
    srv.publish(registry, new InstanceInfo({ serviceKey: SERVICE_KEY, host: '127.0.0.1', port: 0 }));
  } else if (args.registry) {
    throw new Error('unsupported registry: ' + args.registry);
  }

  const addr = await srv.start({ host: '127.0.0.1', port });
  process.stdout.write('READY ' + addr.host + ':' + addr.port + '\n');
  process.stdout.flush && process.stdout.flush();
  const shutdown = async () => {
    try {
      await srv.stop();
    } finally {
      if (registry) await registry.close();
      process.exit(0);
    }
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  // 阻塞
  return new Promise(() => {});
}

async function runClient(addr, message) {
  const [host, portStr] = addr.split(':');
  const c = new Client([host, parseInt(portStr, 10)]);
  try {
    const resp = await c.call(SERVICE_KEY, 'echo',
      [EchoReq.create({ message })], EchoResp);
    console.log('OK ' + resp.message + '|' + resp.from);
  } catch (e) {
    console.log('ERR ' + (e && e.message || e));
  } finally {
    c.close();
  }
}

async function main() {
  const args = parseArgs(process.argv);
  if (args.mode === 'server') {
    await runServer(parseInt(args.port, 10), args);
  } else if (args.mode === 'client') {
    if (!args.addr) { console.log('ERR client: -addr required'); process.exit(2); }
    await runClient(args.addr, args.message);
  } else {
    process.stderr.write('unknown mode: ' + args.mode + '\n');
    process.exit(2);
  }
}

main();
