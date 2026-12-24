'use strict';

// Registry SPI aligned with Java / Go / Python. StaticRegistry is the
// in-process implementation used for local development and tests.

const AP = 1;
const CP = 2;

const { ListenerGroup, notify } = require('./listeners.js');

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
  // 只退订指定监听器；旧实现不支持精确退订时退化为整键退订。
  unsubscribeListener(serviceKey, listener) {
    this.unsubscribe(serviceKey);
  }
  list() { throw new Error('not implemented'); }
  close() { throw new Error('not implemented'); }
}

class StaticRegistry extends Registry {
  constructor() {
    super();
    this._store = new Map();      // serviceKey -> InstanceInfo[]
    this._groups = new Map();     // serviceKey -> ListenerGroup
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
    let group = this._groups.get(serviceKey);
    if (!group) {
      group = new ListenerGroup();
      this._groups.set(serviceKey, group);
    }
    const joined = group.add(listener);
    const current = this._store.get(serviceKey);
    if (joined.hasSnapshot) notify(serviceKey, joined.snapshot, listener);
    else if (current) notify(serviceKey, current.slice(), listener);
  }

  unsubscribe(serviceKey) {
    this._groups.delete(serviceKey);
  }

  unsubscribeListener(serviceKey, listener) {
    const group = this._groups.get(serviceKey);
    if (!group) return false;
    if (!group.remove(listener)) return false;
    if (group.size === 0) this._groups.delete(serviceKey);
    return true;
  }

  list(serviceKey) {
    return (this._store.get(serviceKey) || []).slice();
  }

  close() {
    this._store.clear();
    this._groups.clear();
  }

  _notify(serviceKey, instances) {
    const group = this._groups.get(serviceKey);
    if (!group) return;
    group.publish(serviceKey, instances);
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
