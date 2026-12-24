'use strict';

// ZooKeeper Registry 适配，惰性加载 node-zookeeper-client。
//
// 与 Java racerpc-registry-zookeeper / Go / Python 语义对齐：
//
// * 路径布局 <basePath>/<base64url(serviceKey)>/<host>_<port>-<sequence>；
// * Provider 节点使用 EPHEMERAL_SEQUENTIAL，会话断开后由 ZooKeeper 清理；
// * 会话过期后重建客户端、重新注册全部实例并重挂子节点 watch；
// * 订阅使用一次性子节点 watch，事件到达后重新挂载，列表变化才回调；
// * list 在会话不可用或读取失败时回退最近一次缓存。
//
// 配置项（extra）：basePath / sessionTimeoutMs / connectionTimeoutMs。

const { InstanceInfo, Registry } = require('./registry.js');
const { ListenerGroup, notify } = require('./listeners.js');

const DEFAULT_BASE_PATH = '/racerpc';
const DEFAULT_SESSION_TIMEOUT_MS = 30000;
const DEFAULT_CONNECTION_TIMEOUT_MS = 15000;
const DEFAULT_RECONNECT_DELAY_MS = 1000;
const MAX_RECONNECT_DELAY_MS = 30000;
const EPHEMERAL_SEQUENTIAL = 3;
const NO_NODE = -101;
const SDK_HINT = 'npm install node-zookeeper-client';

let sdkModule;
let sdkLoaded = false;

// node-zookeeper-client 是可选依赖：未安装时包仍可导入，构造时再报错。
function loadSdk() {
  if (!sdkLoaded) {
    sdkLoaded = true;
    try {
      sdkModule = require('node-zookeeper-client');
    } catch (_) {
      sdkModule = null;
    }
  }
  return sdkModule;
}

class ZooKeeperRegistry extends Registry {
  constructor(options) {
    super();
    options = options || {};
    const address = String(options.address || options.serverAddr || '').trim();
    const servers = parseServers(address);
    if (!servers.length) throw new TypeError('zookeeper address is required');
    const sdk = options.sdk || loadSdk();
    if (!sdk || typeof sdk.createClient !== 'function') {
      throw new Error('ZooKeeperRegistry requires node-zookeeper-client, run: ' + SDK_HINT);
    }
    this.address = address;
    this.basePath = resolveBasePath(options);
    this._sdk = sdk;
    this._servers = servers;
    this._sessionTimeoutMs = millisOption(options, 'sessionTimeoutMs', DEFAULT_SESSION_TIMEOUT_MS);
    this._connectionTimeoutMs = millisOption(options, 'connectionTimeoutMs', DEFAULT_CONNECTION_TIMEOUT_MS);
    this._reconnectDelayMs = millisOption(options, 'reconnectDelayMs', DEFAULT_RECONNECT_DELAY_MS);
    this._cache = new Map();           // serviceKey -> InstanceInfo[]
    this._subscriptions = new Map();   // serviceKey -> subscription
    this._registered = new Map();      // instanceKey -> InstanceInfo
    this._registeredPaths = new Map(); // instanceKey -> 临时顺序节点路径
    this._needsReregister = new Set();
    this._sessionLost = false;
    this._registrationChain = Promise.resolve();
    this._maintenanceChain = Promise.resolve();
    this._client = null;
    this._reconnectTimer = null;
    this._reconnectAttempt = 0;
    this._sessionWaiter = null;
    this._closed = false;
    this._ready = this._openSession();
    // 构造期不允许出现 unhandledRejection，调用方按需 await ready()。
    this._ready.catch(() => {});
  }

  /** 等待当前会话可用；会话过期后返回下一次重建并恢复完成的 Promise。 */
  ready() {
    return this._ready;
  }

  isConnected() {
    const client = this._client;
    if (!client || typeof client.getState !== 'function') return false;
    const state = client.getState();
    if (!state || typeof state.getName !== 'function') return false;
    return state.getName() === 'SYNC_CONNECTED';
  }

  // ---- Registry SPI -------------------------------------------------

  async register(instance, options) {
    this._assertOpen();
    validateInstance(instance, 'register');
    // ZooKeeper 只提供临时节点语义，options 保留给 SPI 一致，不改变节点类型。
    return this._serializeRegistration(async () => {
      await this._ready;
      this._requireSession();
      const key = instanceKey(instance);
      const previous = this._registeredPaths.get(key);
      this._registeredPaths.delete(key);
      await this._deleteQuietly(previous);
      let path;
      try {
        path = await this._createEphemeral(instance);
      } catch (error) {
        throw new Error('zookeeper register failed: ' + instance.serviceKey + ' @ ' +
          instance.address() + ', ' + describeError(error));
      }
      this._registered.set(key, instance);
      this._registeredPaths.set(key, path);
      this._needsReregister.delete(key);
    });
  }

  async unregister(instance) {
    this._assertOpen();
    validateInstance(instance, 'unregister');
    return this._serializeRegistration(async () => {
      const key = instanceKey(instance);
      const path = this._registeredPaths.get(key);
      this._registeredPaths.delete(key);
      this._registered.delete(key);
      this._needsReregister.delete(key);
      if (path) {
        await this._deleteQuietly(path);
        return;
      }
      await this._deleteMatching(instance);
    });
  }

  subscribe(serviceKey, options, listener) {
    this._assertOpen();
    if (!String(serviceKey || '').trim()) throw new TypeError('zookeeper serviceKey is required');
    if (typeof listener !== 'function') throw new TypeError('registry listener is required');

    const existing = this._subscriptions.get(serviceKey);
    if (existing && existing.active) {
      const joined = existing.group.add(listener);
      if (joined.hasSnapshot) notify(serviceKey, joined.snapshot, listener);
      return Promise.resolve();
    }

    const subscription = {
      serviceKey,
      path: this.servicePath(serviceKey),
      group: new ListenerGroup(),
      active: true,
      chain: Promise.resolve(),
    };
    subscription.group.add(listener);
    this._subscriptions.set(serviceKey, subscription);
    // 会话未建立时不向调用方抛错，等会话恢复时由 _refreshSubscriptions 挂载 watch。
    return this._ready.then(
      () => this._enqueueRefresh(subscription, true),
      () => undefined).then(() => undefined, () => undefined);
  }

  unsubscribe(serviceKey) {
    const subscription = this._subscriptions.get(serviceKey);
    if (!subscription) return;
    subscription.active = false;
    this._subscriptions.delete(serviceKey);
  }

  unsubscribeListener(serviceKey, listener) {
    const subscription = this._subscriptions.get(serviceKey);
    if (!subscription) return false;
    if (!subscription.group.remove(listener)) return false;
    if (subscription.group.size > 0) return true;
    subscription.active = false;
    this._subscriptions.delete(serviceKey);
    return true;
  }

  async list(serviceKey) {
    this._assertOpen();
    if (!String(serviceKey || '').trim()) throw new TypeError('zookeeper serviceKey is required');
    if (!this.isConnected()) return this._cached(serviceKey);
    let children;
    try {
      children = await this._getChildren(this.servicePath(serviceKey));
    } catch (error) {
      if (isNoNode(error)) {
        this._cache.set(serviceKey, []);
        return [];
      }
      return this._cached(serviceKey);
    }
    const instances = await this._readInstances(serviceKey, children);
    this._cache.set(serviceKey, instances);
    return instances.slice();
  }

  async close() {
    if (this._closed) return;
    this._closed = true;
    this._clearReconnectTimer();
    for (const subscription of this._subscriptions.values()) subscription.active = false;
    this._subscriptions.clear();
    this._registered.clear();
    this._registeredPaths.clear();
    this._needsReregister.clear();
    this._cache.clear();
    const waiter = this._sessionWaiter;
    this._sessionWaiter = null;
    if (waiter) waiter.reject(new Error('zookeeper registry closed'));
    const client = this._client;
    this._client = null;
    if (client) {
      try {
        // 关闭会话，ZooKeeper 负责清理临时节点；未建连或已过期时 close 会抛错。
        client.close();
      } catch (_) {
        // 会话已不可用，临时节点由 ZooKeeper 侧清理。
      }
    }
  }

  // ---- 会话管理 ------------------------------------------------------

  _openSession() {
    const client = this._sdk.createClient(this._servers.join(','), {
      sessionTimeout: this._sessionTimeoutMs,
    });
    this._client = client;
    client.on('expired', () => {
      if (this._client !== client) return;
      this._handleExpired();
    });
    const connected = new Promise((resolve, reject) => {
      let timer = null;
      const settle = (callback, value) => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        client.removeListener('connected', onConnected);
        client.removeListener('authenticationFailed', onAuthFailed);
        callback(value);
      };
      const onConnected = () => settle(resolve);
      const onAuthFailed = () => settle(reject,
        fatalError('zookeeper authentication failed: ' + this.address));
      client.once('connected', onConnected);
      client.once('authenticationFailed', onAuthFailed);
      timer = setTimeout(() => settle(reject, new Error('connect zookeeper ' + this.address +
        ' timed out after ' + this._connectionTimeoutMs + 'ms')), this._connectionTimeoutMs);
      if (timer.unref) timer.unref();
    });
    client.connect();
    return connected;
  }

  // node-zookeeper-client 在会话过期后不会复用原会话，只能重建客户端。
  _handleExpired() {
    if (this._closed) return;
    this._markSessionLost();
    const client = this._client;
    this._client = null;
    if (client) {
      try {
        client.close();
      } catch (_) {
        // 会话过期后 socket 可能已关闭。
      }
    }
    this._awaitNextSession();
    this._scheduleReconnect();
  }

  _markSessionLost() {
    this._sessionLost = true;
    this._registeredPaths.clear();
    for (const key of this._registered.keys()) this._needsReregister.add(key);
  }

  _awaitNextSession() {
    if (this._sessionWaiter) return;
    this._ready = new Promise((resolve, reject) => {
      this._sessionWaiter = { resolve, reject };
    });
    this._ready.catch(() => {});
  }

  _settleSession(error) {
    const waiter = this._sessionWaiter;
    this._sessionWaiter = null;
    if (!waiter) return;
    if (error) waiter.reject(error);
    else waiter.resolve();
  }

  _scheduleReconnect() {
    if (this._closed || this._reconnectTimer) return;
    const attempt = this._reconnectAttempt++;
    const delay = Math.min(this._reconnectDelayMs * Math.pow(2, attempt), MAX_RECONNECT_DELAY_MS);
    this._reconnectTimer = setTimeout(() => {
      this._reconnectTimer = null;
      this._reconnect();
    }, delay);
    // 重连期间必须保持事件循环存活：调用方可能正 await ready()，
    // 若定时器被 unref，Node 20 会在 Promise 挂起时直接结束进程。
    // 生命周期仍由 close() 控制，关闭时会清理该定时器。
  }

  _clearReconnectTimer() {
    if (!this._reconnectTimer) return;
    clearTimeout(this._reconnectTimer);
    this._reconnectTimer = null;
  }

  _reconnect() {
    if (this._closed) return Promise.resolve();
    let connected;
    try {
      connected = this._openSession();
    } catch (_) {
      // 建连参数异常等同步失败：按退避重试，避免定时器里抛出未捕获异常。
      this._scheduleReconnect();
      return Promise.resolve();
    }
    return connected.then(
      () => {
        this._reconnectAttempt = 0;
        return this._runMaintenance(() => this._restoreSession());
      },
      (error) => {
        if (this._closed) return undefined;
        if (error && error.fatal) {
          // 鉴权失败是确定性错误，继续重连只会反复失败。
          this._settleSession(error);
          return undefined;
        }
        this._scheduleReconnect();
        return undefined;
      });
  }

  async _restoreSession() {
    if (this._closed) return;
    const pending = [...this._needsReregister].filter((key) => this._registered.has(key));
    for (const key of pending) {
      const instance = this._registered.get(key);
      try {
        const path = await this._createEphemeral(instance);
        this._registeredPaths.set(key, path);
        this._needsReregister.delete(key);
      } catch (_) {
        // 保留待注册标记：会话再断时重试，连接正常则等下一次恢复。
        this._sessionLost = true;
      }
    }
    const failed = [...this._needsReregister].some((key) => this._registered.has(key));
    if (!failed) this._sessionLost = false;
    if (!this.isConnected()) this._scheduleReconnect();
    await this._refreshSubscriptions();
    this._settleSession();
  }

  async _refreshSubscriptions() {
    for (const subscription of [...this._subscriptions.values()]) {
      if (!subscription.active) continue;
      try {
        await this._enqueueRefresh(subscription, true);
      } catch (_) {
        // 下一次会话恢复再试着挂载。
      }
    }
  }

  // ---- 订阅 ----------------------------------------------------------

  _enqueueRefresh(subscription, ensurePath) {
    const run = subscription.chain.then(
      () => this._refreshSubscription(subscription, ensurePath),
      () => this._refreshSubscription(subscription, ensurePath));
    subscription.chain = run.then(() => undefined, () => undefined);
    return run;
  }

  async _refreshSubscription(subscription, ensurePath) {
    if (!subscription.active || this._closed || !this.isConnected()) return;
    const { serviceKey, path } = subscription;
    if (ensurePath) await this._ensurePath(path);
    let children;
    try {
      children = await this._getChildren(path, () => this._onChildrenChanged(subscription));
    } catch (error) {
      if (!isNoNode(error)) {
        this._notifyCached(subscription);
        return;
      }
      // 服务路径被清空后重新创建，再挂一次 watch。
      try {
        await this._ensurePath(path);
        children = await this._getChildren(path, () => this._onChildrenChanged(subscription));
      } catch (_) {
        this._notifyCached(subscription);
        return;
      }
    }
    const instances = await this._readInstances(serviceKey, children);
    if (!subscription.active || this._closed) return;
    this._cache.set(serviceKey, instances);
    this._notify(subscription, instances);
  }

  _onChildrenChanged(subscription) {
    if (!subscription.active || this._closed) return;
    // watch 是一次性的：回调里只触发重新挂载与读取。
    this._enqueueRefresh(subscription, false).catch(() => {});
  }

  _notify(subscription, instances) {
    if (!subscription.active || this._closed) return;
    // 首次回调即使为空列表也要通知，调用方据此建立空视图。
    subscription.group.publish(subscription.serviceKey, instances);
  }

  _notifyCached(subscription) {
    const cached = this._cache.get(subscription.serviceKey);
    if (!cached) return;
    this._notify(subscription, cached);
  }

  // ---- 节点操作 ------------------------------------------------------

  servicePath(serviceKey) {
    return servicePathOf(this.basePath, serviceKey);
  }

  async _createEphemeral(instance) {
    this._requireSession();
    const servicePath = this.servicePath(instance.serviceKey);
    await this._ensurePath(servicePath);
    const payload = Buffer.from(JSON.stringify(instancePayload(instance)), 'utf8');
    const node = servicePath + '/' + nodePrefix(instance) + '-';
    return this._createNode(node, payload, this._createMode());
  }

  _createMode() {
    const modes = this._sdk.CreateMode;
    return modes && typeof modes.EPHEMERAL_SEQUENTIAL === 'number'
      ? modes.EPHEMERAL_SEQUENTIAL : EPHEMERAL_SEQUENTIAL;
  }

  async _deleteMatching(instance) {
    this._requireSession();
    const servicePath = this.servicePath(instance.serviceKey);
    let children;
    try {
      children = await this._getChildren(servicePath);
    } catch (error) {
      if (isNoNode(error)) return;
      throw error;
    }
    for (const name of children) {
      const childPath = servicePath + '/' + name;
      const found = await this._readInstance(instance.serviceKey, childPath);
      if (!found) continue;
      if (found.host === instance.host && found.port === instance.port) {
        await this._deleteQuietly(childPath);
      }
    }
  }

  async _readInstances(serviceKey, children) {
    const servicePath = this.servicePath(serviceKey);
    const names = children || [];
    const read = await Promise.all(names.map((name) =>
      this._readInstance(serviceKey, servicePath + '/' + name)));
    return dedupeAndSort(read.filter((instance) => instance !== null));
  }

  async _readInstance(serviceKey, path) {
    let data;
    try {
      data = await this._getData(path);
    } catch (_) {
      return null;
    }
    return decodeInstance(serviceKey, data);
  }

  async _deleteQuietly(path) {
    if (!path) return;
    try {
      await this._removeNode(path);
    } catch (_) {
      // 已由会话清理或并发删除。
    }
  }

  _requireSession() {
    this._assertOpen();
    if (!this.isConnected()) {
      throw new Error('zookeeper session not established: ' + this.address);
    }
  }

  _cached(serviceKey) {
    const cached = this._cache.get(serviceKey);
    return cached ? cached.slice() : [];
  }

  _assertOpen() {
    if (this._closed) throw new Error('zookeeper registry closed');
  }

  _serializeRegistration(task) {
    const run = this._registrationChain.then(task, task);
    this._registrationChain = run.then(() => undefined, () => undefined);
    return run;
  }

  _runMaintenance(task) {
    const run = this._maintenanceChain.then(task, task);
    this._maintenanceChain = run.then(() => undefined, () => undefined);
    return run;
  }

  // ---- node-zookeeper-client 回调包装 --------------------------------

  _ensurePath(path) {
    return this._withClient((client) => new Promise((resolve, reject) => {
      client.mkdirp(path, (error) => (error ? reject(error) : resolve()));
    }));
  }

  _createNode(path, data, mode) {
    return this._withClient((client) => new Promise((resolve, reject) => {
      client.create(path, data, mode, (error, created) => {
        if (error) reject(error);
        else resolve(created || path);
      });
    }));
  }

  _getChildren(path, watcher) {
    return this._withClient((client) => new Promise((resolve, reject) => {
      const callback = (error, children) => (error ? reject(error) : resolve(children || []));
      if (watcher) client.getChildren(path, watcher, callback);
      else client.getChildren(path, callback);
    }));
  }

  _getData(path) {
    return this._withClient((client) => new Promise((resolve, reject) => {
      client.getData(path, (error, data) => (error ? reject(error) : resolve(data)));
    }));
  }

  _removeNode(path) {
    return this._withClient((client) => new Promise((resolve, reject) => {
      client.remove(path, (error) => (error ? reject(error) : resolve()));
    }));
  }

  _withClient(operation) {
    const client = this._client;
    if (!client) throw new Error('zookeeper session not established: ' + this.address);
    return operation(client);
  }
}

function resolveBasePath(options) {
  const extra = options.extra || {};
  const configured = String(extra.basePath || '').trim();
  if (configured) return normalizePath(configured);
  const namespace = String(options.namespace || '').trim().replace(/^\/+|\/+$/g, '');
  if (!namespace) return DEFAULT_BASE_PATH;
  return normalizePath(DEFAULT_BASE_PATH + '/' + namespace.replace(/\//g, '-'));
}

function normalizePath(value) {
  let path = String(value || '').trim();
  if (!path.startsWith('/')) path = '/' + path;
  while (path.length > 1 && path.endsWith('/')) path = path.slice(0, -1);
  return path;
}

function servicePathOf(basePath, serviceKey) {
  return basePath + '/' + Buffer.from(String(serviceKey), 'utf8').toString('base64url');
}

function nodePrefix(instance) {
  const raw = instance.host + '_' + instance.port;
  return raw.replace(/[^A-Za-z0-9_.-]/g, '_');
}

function instancePayload(instance) {
  return {
    host: instance.host,
    port: instance.port,
    weight: normalizeWeight(instance.weight),
    transportType: instance.transportType || '',
    metadata: instance.metadata || {},
  };
}

function decodeInstance(serviceKey, payload) {
  if (!payload || !payload.length) return null;
  let data;
  try {
    data = JSON.parse(Buffer.isBuffer(payload) ? payload.toString('utf8') : String(payload));
  } catch (_) {
    return null;
  }
  if (!data || typeof data !== 'object' || Array.isArray(data)) return null;
  const host = String(data.host || '').trim();
  const port = Math.trunc(Number(data.port));
  if (!host || !Number.isFinite(port) || port <= 0) return null;
  const metadata = data.metadata && typeof data.metadata === 'object' && !Array.isArray(data.metadata)
    ? data.metadata : {};
  const converted = {};
  for (const [key, value] of Object.entries(metadata)) converted[String(key)] = String(value);
  return new InstanceInfo({
    serviceKey,
    host,
    port,
    transportType: data.transportType ? String(data.transportType) : '',
    weight: normalizeWeight(data.weight),
    metadata: converted,
  });
}

function normalizeWeight(value) {
  const weight = Number(value);
  return Number.isFinite(weight) && weight > 0 ? weight : 1;
}

function dedupeAndSort(instances) {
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

function parseServers(address) {
  return String(address || '').split(',').map((part) => part.trim()).filter(Boolean);
}

function millisOption(options, name, fallback) {
  const extra = options.extra || {};
  const raw = extra[name] === undefined ? options[name] : extra[name];
  if (raw === undefined || raw === null || String(raw).trim() === '') return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0 || Math.trunc(value) !== value) {
    throw new TypeError('invalid ' + name + ': ' + raw);
  }
  return value;
}

function validateInstance(instance, operation) {
  if (!instance || !String(instance.serviceKey || '').trim()) {
    throw new TypeError('zookeeper ' + operation + ' serviceKey is required');
  }
  if (!String(instance.host || '').trim() || !(instance.port > 0)) {
    throw new TypeError('zookeeper ' + operation + ' host and port are required');
  }
}

function instanceKey(instance) {
  return instance.serviceKey + '@' + instance.address();
}

function isNoNode(error) {
  if (!error) return false;
  const code = typeof error.getCode === 'function' ? error.getCode() : error.code;
  return code === NO_NODE || error.name === 'NO_NODE';
}

function fatalError(message) {
  const error = new Error(message);
  error.fatal = true;
  return error;
}

function describeError(error) {
  if (!error) return 'unknown error';
  return error.message || String(error);
}

module.exports = {
  ZooKeeperRegistry,
  basePath: resolveBasePath,
  servicePath: servicePathOf,
  nodePrefix,
  instancePayload,
  decodeInstance,
  parseServers,
};
