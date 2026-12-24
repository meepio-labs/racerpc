'use strict';

// Registry SPI aligned with Java / Go / Python. StaticRegistry is the
// in-process implementation used for local development and tests.

const AP = 1;
const CP = 2;

class InstanceInfo {
  constructor(options) {
    options = options || {};
    this.serviceKey = options.serviceKey || '';
    this.host = options.host || '';
    this.port = options.port || 0;
    this.transportType = options.transportType || '';
    this.weight = options.weight === undefined ? 1 : options.weight;
    this.metadata = options.metadata || {};
  }

  address() {
    return this.host + ':' + this.port;
  }
}

class RegisterOptions {
  constructor(consistencyLevel = AP, ephemeral = true) {
    this.consistencyLevel = consistencyLevel;
    this.ephemeral = ephemeral;
  }
}

class SubscribeOptions {
  constructor(consistencyLevel = AP) {
    this.consistencyLevel = consistencyLevel;
  }
}

function defaultRegisterOptions() {
  return new RegisterOptions(AP, true);
}

class Registry {
  register() { throw new Error('not implemented'); }
  unregister() { throw new Error('not implemented'); }
  subscribe() { throw new Error('not implemented'); }
  unsubscribe() { throw new Error('not implemented'); }
  list() { throw new Error('not implemented'); }
  close() { throw new Error('not implemented'); }
}

class StaticRegistry extends Registry {
  constructor() {
    super();
    this._store = new Map();      // serviceKey -> InstanceInfo[]
    this._listeners = new Map();  // serviceKey -> listener[]
  }

  register(instance) {
    const instances = this._store.get(instance.serviceKey) || [];
    if (!instances.some((item) => item.address() === instance.address())) {
      instances.push(instance);
      this._store.set(instance.serviceKey, instances);
    }
    this._notify(instance.serviceKey, instances);
  }

  unregister(instance) {
    const instances = this._store.get(instance.serviceKey) || [];
    const filtered = instances.filter((item) => item.address() !== instance.address());
    this._store.set(instance.serviceKey, filtered);
    this._notify(instance.serviceKey, filtered);
  }

  subscribe(serviceKey, options, listener) {
    const listeners = this._listeners.get(serviceKey) || [];
    listeners.push(listener);
    this._listeners.set(serviceKey, listeners);
    const current = this._store.get(serviceKey);
    if (current) listener(serviceKey, current.slice());
  }

  unsubscribe(serviceKey) {
    this._listeners.delete(serviceKey);
  }

  list(serviceKey) {
    return (this._store.get(serviceKey) || []).slice();
  }

  close() {
    this._store.clear();
    this._listeners.clear();
  }

  _notify(serviceKey, instances) {
    const listeners = (this._listeners.get(serviceKey) || []).slice();
    if (!listeners.length) return;
    const snapshot = instances.slice();
    for (const listener of listeners) {
      try { listener(serviceKey, snapshot); } catch (_) { /* listener isolation */ }
    }
  }
}

const exported = {
  AP,
  CP,
  InstanceInfo,
  RegisterOptions,
  SubscribeOptions,
  defaultRegisterOptions,
  Registry,
  StaticRegistry,
};

Object.defineProperty(exported, 'NacosRegistry', {
  enumerable: true,
  get() { return require('./nacos.js').NacosRegistry; },
});

Object.defineProperty(exported, 'ConsulRegistry', {
  enumerable: true,
  get() { return require('./consul.js').ConsulRegistry; },
});

Object.defineProperty(exported, 'ZooKeeperRegistry', {
  enumerable: true,
  get() { return require('./zookeeper.js').ZooKeeperRegistry; },
});

module.exports = exported;
