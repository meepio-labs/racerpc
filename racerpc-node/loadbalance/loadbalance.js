'use strict';

// Cluster load-balance strategies aligned with Java, Go, and Python.
// Names are case-insensitive; unknown names fall back to weighted random.

const crypto = require('node:crypto');

const LOAD_BALANCE_RANDOM = 'random';
const LOAD_BALANCE_ROUND_ROBIN = 'roundrobin';
const LOAD_BALANCE_LEAST_ACTIVE = 'leastactive';
const LOAD_BALANCE_CONSISTENT_HASH = 'consistenthash';

const CONSISTENT_HASH_REPLICAS = 160;

class Endpoint {
  constructor(instance, client) {
    this.instance = instance;
    this.client = client;
  }
}

class Invocation {
  constructor(serviceKey, methodName, args) {
    this.serviceKey = serviceKey;
    this.methodName = methodName;
    this.args = args || [];
  }

  hashKey() {
    const parts = [Buffer.from(this.methodName, 'utf8')];
    for (const arg of this.args) {
      if (!arg) {
        parts.push(Buffer.from('nil', 'utf8'));
        continue;
      }
      parts.push(Buffer.from(arg.$type ? arg.$type.name : 'object', 'utf8'));
      try {
        parts.push(Buffer.from(arg.$type.encode(arg).finish()));
      } catch (_) {
        parts.push(Buffer.from(String(arg), 'utf8'));
      }
    }
    return Buffer.concat(parts);
  }
}

class LoadBalancer {
  selectIndex() { throw new Error('not implemented'); }
  onCallStart() {}
  onCallEnd() {}
  typeName() { throw new Error('not implemented'); }
}

function newLoadBalancer(name, logger) {
  const normalized = String(name || '').trim().toLowerCase() || LOAD_BALANCE_RANDOM;
  switch (normalized) {
    case LOAD_BALANCE_RANDOM:
      return new RandomLoadBalance();
    case LOAD_BALANCE_ROUND_ROBIN:
      return new RoundRobinLoadBalance();
    case LOAD_BALANCE_LEAST_ACTIVE:
      return new LeastActiveLoadBalance();
    case LOAD_BALANCE_CONSISTENT_HASH:
      return new ConsistentHashLoadBalance();
    default:
      if (typeof logger === 'function') {
        logger('warn', 'unknown load balance strategy, falling back to random',
          { strategy: name, fallback: LOAD_BALANCE_RANDOM });
      }
      return new RandomLoadBalance();
  }
}

class RandomLoadBalance extends LoadBalancer {
  selectIndex(endpoints) { return weightedRandomIndex(endpoints); }
  typeName() { return LOAD_BALANCE_RANDOM; }
}

function weightedRandomIndex(endpoints) {
  if (!endpoints.length) return -1;
  if (endpoints.length === 1) return 0;
  const weights = endpoints.map((endpoint) => weightOf(endpoint.instance));
  const total = weights.reduce((sum, value) => sum + value, 0);
  const sameWeight = weights.every((value) => value === weights[0]);
  if (total <= 0 || sameWeight) {
    return Math.floor(Math.random() * endpoints.length);
  }
  let offset = Math.random() * total;
  for (let i = 0; i < endpoints.length; i++) {
    offset -= weights[i];
    if (offset < 0) return i;
  }
  return endpoints.length - 1;
}

function weightOf(instance) {
  const weight = Number(instance && instance.weight);
  return Number.isFinite(weight) ? Math.max(0, weight) : 0;
}

class RoundRobinLoadBalance extends LoadBalancer {
  constructor() {
    super();
    this._counters = new Map();
  }

  selectIndex(endpoints, invocation) {
    if (!endpoints.length) return -1;
    const counter = this._counters.get(invocation.serviceKey) || 0;
    this._counters.set(invocation.serviceKey, counter + 1);
    return counter % endpoints.length;
  }

  typeName() { return LOAD_BALANCE_ROUND_ROBIN; }
}

class LeastActiveLoadBalance extends LoadBalancer {
  constructor() {
    super();
    this._active = new Map();
  }

  selectIndex(endpoints, invocation) {
    if (!endpoints.length) return -1;
    if (endpoints.length === 1) return 0;
    let least = null;
    let candidates = [];
    let candidateIndices = [];
    for (let index = 0; index < endpoints.length; index++) {
      const active = this._active.get(this._key(endpoints[index], invocation)) || 0;
      if (least === null || active < least) {
        least = active;
        candidates = [endpoints[index]];
        candidateIndices = [index];
      } else if (active === least) {
        candidates.push(endpoints[index]);
        candidateIndices.push(index);
      }
    }
    const selected = weightedRandomIndex(candidates);
    return selected < 0 ? -1 : candidateIndices[selected];
  }

  onCallStart(endpoint, invocation) {
    const key = this._key(endpoint, invocation);
    this._active.set(key, (this._active.get(key) || 0) + 1);
  }

  onCallEnd(endpoint, invocation) {
    const key = this._key(endpoint, invocation);
    const value = (this._active.get(key) || 0) - 1;
    if (value > 0) this._active.set(key, value);
    else this._active.delete(key);
  }

  _key(endpoint, invocation) {
    return invocation.serviceKey + '#' + invocation.methodName + '#' + endpoint.instance.address();
  }

  typeName() { return LOAD_BALANCE_LEAST_ACTIVE; }
}

class HashRing {
  constructor(endpoints) {
    this._weights = new Map();
    const nodes = [];
    for (const endpoint of endpoints) {
      const address = endpoint.instance.address();
      this._weights.set(address, endpoint.instance.weight);
      for (let replica = 0; replica < CONSISTENT_HASH_REPLICAS; replica++) {
        nodes.push({ hash: hashKey(address + '#' + replica), instance: endpoint.instance });
      }
    }
    nodes.sort((a, b) => a.hash - b.hash);
    this._hashes = nodes.map((node) => node.hash);
    this._nodes = nodes.map((node) => node.instance);
  }

  matches(endpoints) {
    if (endpoints.length !== this._weights.size) return false;
    for (const endpoint of endpoints) {
      const address = endpoint.instance.address();
      if (!this._weights.has(address) || this._weights.get(address) !== endpoint.instance.weight) {
        return false;
      }
    }
    return true;
  }

  select(key) {
    if (!this._hashes.length) return null;
    let low = 0;
    let high = this._hashes.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (this._hashes[mid] < key) low = mid + 1;
      else high = mid;
    }
    if (low === this._hashes.length) low = 0;
    return this._nodes[low].address();
  }
}

class ConsistentHashLoadBalance extends LoadBalancer {
  constructor() {
    super();
    this._rings = new Map();
  }

  selectIndex(endpoints, invocation) {
    if (!endpoints.length) return -1;
    if (endpoints.length === 1) return 0;
    const methodKey = invocation.serviceKey + '.' + invocation.methodName;
    let ring = this._rings.get(methodKey);
    if (!ring || !ring.matches(endpoints)) {
      ring = new HashRing(endpoints);
      this._rings.set(methodKey, ring);
    }
    const selected = ring.select(hashKey(invocation.hashKey()));
    for (let i = 0; i < endpoints.length; i++) {
      if (endpoints[i].instance.address() === selected) return i;
    }
    return -1;
  }

  typeName() { return LOAD_BALANCE_CONSISTENT_HASH; }
}

function hashKey(value) {
  const digest = crypto.createHash('md5').update(value).digest();
  return digest.readUInt32LE(0);
}

module.exports = {
  LOAD_BALANCE_RANDOM,
  LOAD_BALANCE_ROUND_ROBIN,
  LOAD_BALANCE_LEAST_ACTIVE,
  LOAD_BALANCE_CONSISTENT_HASH,
  Endpoint,
  Invocation,
  newLoadBalancer,
  RandomLoadBalance,
  RoundRobinLoadBalance,
  LeastActiveLoadBalance,
  ConsistentHashLoadBalance,
};
