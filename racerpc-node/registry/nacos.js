'use strict';

const http = require('node:http');
const https = require('node:https');
const { URL, URLSearchParams } = require('node:url');

const {
  AP, CP, InstanceInfo, RegisterOptions, SubscribeOptions, defaultRegisterOptions,
  Registry,
} = require('./registry.js');
const { ListenerGroup, notify } = require('./listeners.js');

const DEFAULT_GROUP = 'DEFAULT_GROUP';

/**
 * Nacos 2.x OpenAPI 注册中心适配，不依赖额外 npm 包。
 * AP 注册临时实例，CP 注册持久实例；list 失败时回退最近一次缓存。
 * subscribe 使用周期拉取，适合 Node SDK 的轻量服务发现场景。
 */
class NacosRegistry extends Registry {
  constructor(options) {
    super();
    options = options || {};
    const address = options.serverAddr || options.address;
    if (!address) throw new TypeError('nacos serverAddr is required');
    this._serverAddr = normalizeServerAddress(address);
    this._namespace = options.namespace || '';
    this._groupName = options.groupName || options.group || DEFAULT_GROUP;
    this._clusterName = options.clusterName || options.cluster || 'DEFAULT';
    this._username = options.username || '';
    this._password = options.password || '';
    this._accessToken = options.accessToken || '';
    this._requestTimeoutMs = positiveNumber(options.requestTimeoutMs, 5000);
    this._pollIntervalMs = positiveNumber(options.pollIntervalMs, 5000);
    this._transport = options.transport || requestHttp;
    this._cache = new Map();
    this._subscriptions = new Map();
    this._ephemeral = new Map();
    this._closed = false;
  }

  async register(instance, options) {
    this._assertOpen();
    if (!instance || !instance.serviceKey) throw new Error('nacos instance serviceKey is required');
    options = options || defaultRegisterOptions();
    const metadata = Object.assign({}, instance.metadata || {});
    if (instance.transportType) metadata.transportType = instance.transportType;
    await this._request('POST', '/nacos/v1/ns/instance', {
      serviceName: instance.serviceKey,
      groupName: this._groupName,
      namespaceId: this._namespace,
      clusterName: this._clusterName,
      ip: instance.host,
      port: instance.port,
      weight: instance.weight,
      enable: true,
      ephemeral: options.consistencyLevel !== CP,
      metadata: JSON.stringify(metadata),
    });
    this._ephemeral.set(this._instanceKey(instance), options.consistencyLevel !== CP);
  }

  async unregister(instance) {
    this._assertOpen();
    const key = this._instanceKey(instance);
    const ephemeral = this._ephemeral.has(key)
      ? this._ephemeral.get(key)
      : true;
    await this._request('DELETE', '/nacos/v1/ns/instance', {
      serviceName: instance.serviceKey,
      groupName: this._groupName,
      namespaceId: this._namespace,
      clusterName: this._clusterName,
      ephemeral,
      ip: instance.host,
      port: instance.port,
    });
    this._cache.delete(instance.serviceKey);
    this._ephemeral.delete(key);
  }

  subscribe(serviceKey, options, listener) {
    this._assertOpen();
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
      fingerprint: '',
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
        // list 自身已有缓存兜底；网络持续不可用时保留最后一次成功推送。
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
      const response = await this._request('GET', '/nacos/v1/ns/instance/list', {
        serviceName: serviceKey,
        groupName: this._groupName,
        namespaceId: this._namespace,
        clusters: this._clusterName,
        healthyOnly: true,
      });
      const payload = parseJson(response.body, 'nacos instance list');
      const instances = convertInstances(payload, serviceKey);
      this._cache.set(serviceKey, instances);
      return instances.slice();
    } catch (error) {
      const cached = this._cache.get(serviceKey);
      if (cached) return cached.slice();
      throw error;
    }
  }

  close() {
    if (this._closed) return;
    this._closed = true;
    for (const subscription of this._subscriptions.values()) {
      subscription.closed = true;
      if (subscription.timer) clearInterval(subscription.timer);
    }
    this._subscriptions.clear();
    this._cache.clear();
    this._ephemeral.clear();
  }

  _release(serviceKey, subscription) {
    subscription.closed = true;
    if (subscription.timer) clearInterval(subscription.timer);
    if (this._subscriptions.get(serviceKey) === subscription) {
      this._subscriptions.delete(serviceKey);
    }
  }

  // 同一个 host:port 可能注册到不同 serviceKey，注销时需要按服务区分持久化语义。
  _instanceKey(instance) {
    return instance.serviceKey + '@' + instance.address();
  }

  async _request(method, path, params, allowTokenRefresh = true) {
    const token = await this._ensureToken(false);
    const query = new URLSearchParams();
    for (const [key, value] of Object.entries(params || {})) {
      if (value === undefined || value === null) continue;
      query.set(key, String(value));
    }
    if (token) query.set('accessToken', token);
    const requestUrl = this._serverAddr + path + '?' + query.toString();
    const response = await this._transport({
      method,
      url: requestUrl,
      headers: { 'User-Agent': 'racerpc-node/1.0' },
      timeoutMs: this._requestTimeoutMs,
    });
    if ((response.statusCode === 401 || response.statusCode === 403) &&
        this._username && allowTokenRefresh) {
      await this._ensureToken(true);
      return this._request(method, path, params, false);
    }
    if (response.statusCode < 200 || response.statusCode >= 300) {
      throw new Error('nacos ' + method + ' ' + path + ' failed: HTTP ' +
        response.statusCode + ' ' + String(response.body || ''));
    }
    return response;
  }

  async _ensureToken(force) {
    if (!this._username) return '';
    if (this._accessToken && !force) return this._accessToken;
    const body = new URLSearchParams({
      username: this._username,
      password: this._password,
    }).toString();
    const response = await this._transport({
      method: 'POST',
      url: this._serverAddr + '/nacos/v1/auth/login',
      headers: {
        'Content-Type': 'application/x-www-form-urlencoded',
        'User-Agent': 'racerpc-node/1.0',
      },
      body,
      timeoutMs: this._requestTimeoutMs,
    });
    if (response.statusCode < 200 || response.statusCode >= 300) {
      throw new Error('nacos login failed: HTTP ' + response.statusCode);
    }
    const payload = parseJson(response.body, 'nacos login');
    if (!payload.accessToken) throw new Error('nacos login response has no accessToken');
    this._accessToken = payload.accessToken;
    return this._accessToken;
  }

  _assertOpen() {
    if (this._closed) throw new Error('nacos registry closed');
  }
}

function normalizeServerAddress(address) {
  let normalized = String(address).trim().replace(/\/+$/, '');
  if (!/^https?:\/\//i.test(normalized)) normalized = 'http://' + normalized;
  return normalized;
}

function positiveNumber(value, fallback) {
  const number = Number(value);
  return Number.isFinite(number) && number > 0 ? number : fallback;
}

function parseJson(body, operation) {
  try {
    return JSON.parse(body || '{}');
  } catch (error) {
    throw new Error(operation + ' returned invalid JSON: ' + error.message);
  }
}

function convertInstances(payload, serviceKey) {
  const result = [];
  for (const host of (payload && payload.hosts) || []) {
    const metadata = readMetadata(host.metadata);
    result.push(new InstanceInfo({
      serviceKey,
      host: host.ip || '',
      port: Number(host.port) || 0,
      weight: host.weight === undefined ? 1 : Number(host.weight),
      transportType: metadata.transportType || '',
      metadata,
    }));
  }
  return result;
}

function readMetadata(value) {
  if (!value) return {};
  if (typeof value === 'object') return Object.assign({}, value);
  try {
    return JSON.parse(value);
  } catch (_) {
    return {};
  }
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
    const request = client.request(target, {
      method: options.method,
      headers: options.headers,
      timeout: options.timeoutMs,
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
    request.on('timeout', () => request.destroy(new Error('nacos request timed out')));
    request.on('error', reject);
    if (options.body) request.write(options.body);
    request.end();
  });
}

module.exports = {
  NacosRegistry,
  convertInstances,
  requestHttp,
};
