'use strict';

// Registry-backed cluster client aligned with Go and Python.

const { Client, RpcError } = require('../client/client.js');
const { Endpoint, Invocation, newLoadBalancer } = require('../loadbalance/loadbalance.js');
const { AP, SubscribeOptions } = require('../registry/registry.js');

class ClusterClient {
  constructor(registry, options) {
    options = options || {};
    this._registry = registry;
    this._clientOptions = {
      autoReconnect: options.autoReconnect !== false,
      reconnectInitialMs: options.reconnectInitialMs,
      reconnectMaxMs: options.reconnectMaxMs,
      heartbeatIntervalMs: options.heartbeatIntervalMs,
      heartbeatTimeoutMs: options.heartbeatTimeoutMs,
      tls: options.tls,
      logger: options.logger,
    };
    this._balancer = newLoadBalancer(options.loadBalance, options.logger);
    this._retries = Math.max(0, Number(options.retries) || 0);
    this._idempotent = !!options.idempotent;
    this._pools = new Map(); // serviceKey -> Endpoint[]
    this._closed = false;
  }

  subscribe(serviceKey) {
    return this._registry.subscribe(serviceKey, new SubscribeOptions(AP),
      (svc, instances) => this._onInstances(svc, instances));
  }

  _onInstances(serviceKey, instances) {
    const native = (instances || []).filter((instance) =>
      !instance.transportType || instance.transportType === 'native');
    const old = this._pools.get(serviceKey) || [];
    const addresses = new Set(native.map((instance) => instance.address()));
    const existing = new Map();
    for (const endpoint of old) {
      if (!addresses.has(endpoint.instance.address())) {
        endpoint.client.close();
      } else {
        existing.set(endpoint.instance.address(), endpoint.client);
      }
    }
    const pool = [];
    for (const instance of native) {
      let client = existing.get(instance.address());
      if (!client) {
        try {
          client = new Client([instance.host, instance.port], this._clientOptions);
        } catch (_) {
          continue;
        }
      }
      pool.push(new Endpoint(instance, client));
    }
    this._pools.set(serviceKey, pool);
  }

  async call(serviceKey, methodName, args, outCtor, callOptions) {
    if (this._closed) throw new Error('cluster client closed');
    const pool = (this._pools.get(serviceKey) || []).slice();
    if (!pool.length) throw new Error('no available instance for ' + serviceKey);

    callOptions = callOptions || {};
    let retries = callOptions.retries === undefined
      ? this._retries : Math.max(0, Number(callOptions.retries) || 0);
    const idempotent = callOptions.idempotent === undefined
      ? this._idempotent : !!callOptions.idempotent;
    if (!idempotent) retries = 0;

    const invocation = new Invocation(serviceKey, methodName, args);
    const attempted = new Set();
    let lastError = null;
    for (let attempt = 0; attempt <= retries; attempt++) {
      if (attempted.size >= pool.length) attempted.clear();
      const candidates = pool.filter((endpoint) =>
        !attempted.has(endpoint.instance.address()));
      const index = this._balancer.selectIndex(candidates, invocation);
      if (index < 0 || index >= candidates.length) {
        if (lastError) throw lastError;
        throw new Error('no available instance for ' + serviceKey);
      }
      const endpoint = candidates[index];
      attempted.add(endpoint.instance.address());
      this._balancer.onCallStart(endpoint, invocation);
      try {
        return await endpoint.client.call(serviceKey, methodName, args, outCtor);
      } catch (error) {
        lastError = error;
        if (attempt === retries || !isRetryable(error)) throw error;
      } finally {
        this._balancer.onCallEnd(endpoint, invocation);
      }
    }
    throw lastError;
  }

  close() {
    this._closed = true;
    for (const pool of this._pools.values()) {
      for (const endpoint of pool) endpoint.client.close();
    }
    this._pools.clear();
  }
}

function isRetryable(error) {
  return error instanceof RpcError && (error.code === 'NETWORK' || error.code === 'TIMEOUT');
}

module.exports = { ClusterClient };
