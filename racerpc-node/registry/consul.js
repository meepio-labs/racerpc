'use strict';

const http = require('node:http');
const https = require('node:https');
const crypto = require('node:crypto');
const { URL } = require('node:url');

const {
  InstanceInfo, Registry, defaultRegisterOptions,
} = require('./registry.js');
const { ListenerGroup, notify } = require('./listeners.js');

const DEFAULT_TTL_SECONDS = 30;
const DEFAULT_POLL_INTERVAL_MS = 5000;
const MIN_POLL_INTERVAL_MS = 200;
const DEFAULT_CONNECT_TIMEOUT_MS = 2000;
const DEFAULT_READ_TIMEOUT_MS = 3000;

/**
 * Consul Agent HTTP API 注册中心适配，不依赖额外 npm 包。
 *
 * 与 Java racerpc-registry-consul / Go / Python 语义对齐：临时实例附带 TTL
 * check 并按 TTL/3 续约；subscribe 按 pollIntervalMs 轮询健康接口，列表变化
 * 才回调；list 失败回退最近一次缓存。
 */
class ConsulRegistry extends Registry {
  constructor(options) {
    super();
    options = options || {};
    const address = options.address || options.serverAddr;
    if (!address) throw new TypeError('consul address is required');
    this._baseUrl = normalizeBaseUrl(address);
    const extra = options.extra || {};
    this._token = String(options.token || extra.token || '').trim();
    this._username = options.username || '';
    this._password = options.password || '';
    this._namespace = String(options.namespace || '').trim();
    this._ttlSeconds = Math.max(1, integerOption(options.ttlSeconds, DEFAULT_TTL_SECONDS));
    this._pollIntervalMs = Math.max(MIN_POLL_INTERVAL_MS,
      integerOption(options.pollIntervalMs, DEFAULT_POLL_INTERVAL_MS));
    this._connectTimeoutMs = integerOption(options.connectTimeoutMs, DEFAULT_CONNECT_TIMEOUT_MS);
    this._readTimeoutMs = integerOption(options.readTimeoutMs, DEFAULT_READ_TIMEOUT_MS);
    this._transport = options.transport || requestHttp;
    this._cache = new Map();
    this._subscriptions = new Map();
    this._registrations = new Map();
    this._closed = false;
  }

  async register(instance, options) {
    this._assertOpen();
    validateInstance(instance);
    options = options || defaultRegisterOptions();
    const serviceId = this._serviceId(instance);
    const body = {
      ID: serviceId,
      Name: this._serviceName(instance.serviceKey),
      Address: instance.host,
      Port: instance.port,
      Tags: [
        'racerpc',
        'serviceKey=' + instance.serviceKey,
        'transportType=' + (instance.transportType || ''),
      ],
      Meta: consulMetadata(instance),
      Weights: { Passing: consulWeight(instance.weight) },
    };
    if (options.ephemeral) {
      body.Check = {
        TTL: this._ttlSeconds + 's',
        Status: 'passing',
        DeregisterCriticalServiceAfter: deregisterAfter(this._ttlSeconds) + 's',
      };
    }
    await this._request('PUT', '/v1/agent/service/register', body);

    const key = instanceKey(instance);
    const registration = { serviceId, timer: null };
    const previous = this._registrations.get(key);
    this._registrations.set(key, registration);
    if (previous && previous.timer) clearInterval(previous.timer);
    if (options.ephemeral) this._startKeepalive(registration);
  }

  async unregister(instance) {
    this._assertOpen();
    const key = instanceKey(instance);
    const registration = this._registrations.get(key);
    this._registrations.delete(key);
    if (registration && registration.timer) clearInterval(registration.timer);
    const serviceId = registration ? registration.serviceId : this._serviceId(instance);
    await this._request('PUT', '/v1/agent/service/deregister/' + encodeURIComponent(serviceId));
    this._cache.delete(instance.serviceKey);
  }

  subscribe(serviceKey, options, listener) {
    this._assertOpen();
    if (!String(serviceKey || '').trim()) throw new TypeError('consul serviceKey is required');
    if (typeof listener !== 'function') throw new TypeError('registry listener is required');

    const existing = this._subscriptions.get(serviceKey);
    if (existing && !existing.closed) {
      const joined = existing.group.add(listener);
      if (joined.hasSnapshot) notify(serviceKey, joined.snapshot, listener);
      return Promise.resolve();
    }

    const subscription = {
      group: new ListenerGroup(),
      timer: null,
      running: false,
      closed: false,
      fingerprint: null,
    };
    subscription.group.add(listener);
    this._subscriptions.set(serviceKey, subscription);
    const poll = async () => {
      if (subscription.closed || subscription.running) return;
      subscription.running = true;
      try {
        const instances = await this.list(serviceKey);
        if (subscription.closed) return;
        const fingerprint = instanceFingerprint(instances);
        if (fingerprint === subscription.fingerprint) return;
        subscription.fingerprint = fingerprint;
        subscription.group.publish(serviceKey, instances);
      } catch (_) {
        // list 自身有缓存兜底；持续不可用时保留最后一次成功推送。
      } finally {
        subscription.running = false;
      }
    };
    subscription.timer = setInterval(poll, this._pollIntervalMs);
    if (typeof subscription.timer.unref === 'function') subscription.timer.unref();
    return poll();
  }

  unsubscribe(serviceKey) {
    const subscription = this._subscriptions.get(serviceKey);
    if (!subscription) return;
    this._release(serviceKey, subscription);
  }

  unsubscribeListener(serviceKey, listener) {
    const subscription = this._subscriptions.get(serviceKey);
    if (!subscription) return false;
    if (!subscription.group.remove(listener)) return false;
    if (subscription.group.size > 0) return true;
    this._release(serviceKey, subscription);
    return true;
  }

  async list(serviceKey) {
    this._assertOpen();
    try {
      const instances = await this._fetch(serviceKey);
      this._cache.set(serviceKey, instances);
      return instances.slice();
    } catch (_) {
      const cached = this._cache.get(serviceKey);
      return cached ? cached.slice() : [];
    }
  }

  async close() {
    if (this._closed) return;
    this._closed = true;
    for (const subscription of this._subscriptions.values()) {
      subscription.closed = true;
      if (subscription.timer) clearInterval(subscription.timer);
    }
    this._subscriptions.clear();
    const registrations = Array.from(this._registrations.values());
    this._registrations.clear();
    for (const registration of registrations) {
      if (registration.timer) clearInterval(registration.timer);
      try {
        await this._request('PUT',
          '/v1/agent/service/deregister/' + encodeURIComponent(registration.serviceId));
      } catch (_) {
        // 关闭阶段尽力注销，Agent 不可达时依赖 TTL 过期由 Consul 清理。
      }
    }
    this._cache.clear();
  }

  _release(serviceKey, subscription) {
    subscription.closed = true;
    if (subscription.timer) clearInterval(subscription.timer);
    if (this._subscriptions.get(serviceKey) === subscription) {
      this._subscriptions.delete(serviceKey);
    }
  }

  async _fetch(serviceKey) {
    const path = '/v1/health/service/' + encodeURIComponent(this._serviceName(serviceKey)) +
      '?passing=true';
    const body = await this._request('GET', path);
    const entries = parseJson(body, 'consul health');
    const instances = [];
    for (const entry of Array.isArray(entries) ? entries : []) {
      const service = (entry && entry.Service) || {};
      const node = (entry && entry.Node) || {};
      const host = String(service.Address || node.Address || '').trim();
      const port = Number(service.Port) || 0;
      if (!host || port <= 0) continue;
      const metadata = {};
      for (const [key, value] of Object.entries(service.Meta || {})) {
        metadata[key] = String(value);
      }
      let weight = 1;
      if (metadata.weight && String(metadata.weight).trim()) {
        const parsed = Number(metadata.weight);
        if (Number.isFinite(parsed)) weight = parsed;
      } else if (service.Weights && service.Weights.Passing > 0) {
        weight = Number(service.Weights.Passing);
      }
      instances.push(new InstanceInfo({
        serviceKey,
        host,
        port,
        transportType: metadata.transportType || '',
        weight,
        metadata,
      }));
    }
    return dedupeInstances(instances);
  }

  _startKeepalive(registration) {
    const interval = Math.max(300, Math.round(this._ttlSeconds * 1000 / 3));
    registration.timer = setInterval(() => {
      this._request('PUT',
        '/v1/agent/check/pass/service:' + encodeURIComponent(registration.serviceId))
        .catch(() => { /* 下一轮重试，连续失败由 Consul TTL 判定不健康 */ });
    }, interval);
    if (typeof registration.timer.unref === 'function') registration.timer.unref();
  }

  async _request(method, path, body) {
    const headers = { Accept: 'application/json', 'User-Agent': 'racerpc-node/1.0' };
    let payload;
    if (body !== undefined && body !== null) {
      payload = JSON.stringify(body);
      headers['Content-Type'] = 'application/json';
    }
    if (this._token) headers['X-Consul-Token'] = this._token;
    if (this._username) {
      const credentials = this._username + ':' + this._password;
      headers.Authorization = 'Basic ' + Buffer.from(credentials, 'utf8').toString('base64');
    }
    const response = await this._transport({
      method,
      url: this._baseUrl + path,
      headers,
      body: payload,
      timeoutMs: this._readTimeoutMs,
      connectTimeoutMs: this._connectTimeoutMs,
    });
    if (response.statusCode < 200 || response.statusCode >= 300) {
      throw new Error('consul ' + method + ' ' + path + ' failed: HTTP ' +
        response.statusCode + ' ' + String(response.body || '').slice(0, 200));
    }
    return response.body || '';
  }

  _serviceName(serviceKey) {
    const hashed = this._namespace ? this._namespace + '/' + serviceKey : serviceKey;
    const digest = crypto.createHash('sha256').update(hashed, 'utf8').digest('hex');
    return 'racerpc-' + digest.slice(0, 32);
  }

  _serviceId(instance) {
    return this._serviceName(instance.serviceKey) + '-' + sanitize(instance.host) +
      '-' + instance.port;
  }

  _assertOpen() {
    if (this._closed) throw new Error('consul registry closed');
  }
}

function normalizeBaseUrl(address) {
  let value = String(address).trim().replace(/\/+$/, '');
  if (!/^https?:\/\//i.test(value)) value = 'http://' + value;
  return value;
}

function integerOption(value, fallback) {
  const number = Number(value);
  return Number.isFinite(number) && number > 0 ? Math.trunc(number) : fallback;
}

function parseJson(body, operation) {
  try {
    return JSON.parse(body || '[]');
  } catch (error) {
    throw new Error(operation + ' returned invalid JSON: ' + error.message);
  }
}

function validateInstance(instance) {
  if (!instance || !String(instance.serviceKey || '').trim()) {
    throw new Error('consul instance serviceKey is required');
  }
  if (!String(instance.host || '').trim() || !(instance.port > 0)) {
    throw new Error('consul instance host and port are required');
  }
}

function instanceKey(instance) {
  return instance.serviceKey + '@' + instance.address();
}

function consulMetadata(instance) {
  const metadata = {
    serviceKey: instance.serviceKey,
    weight: String(instance.weight),
  };
  if (instance.transportType) metadata.transportType = instance.transportType;
  for (const [key, value] of Object.entries(instance.metadata || {})) {
    if (!key || Object.prototype.hasOwnProperty.call(metadata, key)) continue;
    metadata[key] = String(value);
  }
  return metadata;
}

function consulWeight(weight) {
  const rounded = Math.round(Number(weight));
  return Number.isFinite(rounded) && rounded >= 1 ? rounded : 1;
}

function deregisterAfter(ttlSeconds) {
  return Math.max(60, ttlSeconds * 3);
}

function sanitize(value) {
  return String(value).replace(/[^A-Za-z0-9_.-]/g, '_');
}

function dedupeInstances(instances) {
  const sorted = instances.slice().sort((left, right) => {
    const a = left.address();
    const b = right.address();
    return a < b ? -1 : a > b ? 1 : 0;
  });
  const seen = new Set();
  const result = [];
  for (const instance of sorted) {
    if (seen.has(instance.address())) continue;
    seen.add(instance.address());
    result.push(instance);
  }
  return result;
}

function instanceFingerprint(instances) {
  return JSON.stringify((instances || []).map((instance) => ({
    serviceKey: instance.serviceKey,
    host: instance.host,
    port: instance.port,
    transportType: instance.transportType,
    weight: instance.weight,
    metadata: instance.metadata,
  })).sort((a, b) => {
    const left = a.host + ':' + a.port;
    const right = b.host + ':' + b.port;
    return left < right ? -1 : left > right ? 1 : 0;
  }));
}

function requestHttp(options) {
  return new Promise((resolve, reject) => {
    const target = new URL(options.url);
    const client = target.protocol === 'https:' ? https : http;
    const connectTimeoutMs = options.connectTimeoutMs || options.timeoutMs;
    const request = client.request(target, {
      method: options.method,
      headers: options.headers,
      timeout: connectTimeoutMs,
    }, (response) => {
      let body = '';
      response.setEncoding('utf8');
      response.on('data', (chunk) => { body += chunk; });
      response.on('end', () => resolve({
        statusCode: response.statusCode || 0,
        headers: response.headers,
        body,
      }));
    });
    request.on('socket', (socket) => {
      socket.setTimeout(connectTimeoutMs);
      socket.once(target.protocol === 'https:' ? 'secureConnect' : 'connect', () => {
        socket.setTimeout(options.timeoutMs);
      });
    });
    request.on('timeout', () => request.destroy(new Error('consul request timed out')));
    request.on('error', reject);
    if (options.body) request.write(options.body);
    request.end();
  });
}

module.exports = {
  ConsulRegistry,
  requestHttp,
};
