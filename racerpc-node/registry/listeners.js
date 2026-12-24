'use strict';

// 同一服务键上的本地监听器组。
//
// 多个客户端可能订阅同一个 serviceKey。注册中心只建立一份原生订阅 /
// watch / 轮询器，事件在这里扇出给全部监听器；退订按监听器身份精确
// 移除，最后一个监听器移除后由注册中心释放原生资源。

function sameInstances(left, right) {
  if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) {
    return false;
  }
  for (let index = 0; index < left.length; index++) {
    const a = left[index];
    const b = right[index];
    if (a.serviceKey !== b.serviceKey ||
        a.address() !== b.address() ||
        Number(a.weight) !== Number(b.weight) ||
        String(a.transportType || '') !== String(b.transportType || '') ||
        !sameMetadata(a.metadata, b.metadata)) {
      return false;
    }
  }
  return true;
}

function sameMetadata(left, right) {
  const a = left || {};
  const b = right || {};
  const aKeys = Object.keys(a);
  const bKeys = Object.keys(b);
  if (aKeys.length !== bKeys.length) return false;
  for (const key of aKeys) {
    if (String(a[key]) !== String(b[key])) return false;
  }
  return true;
}

function notify(serviceKey, instances, listener) {
  try {
    listener(serviceKey, instances);
  } catch (_) {
    // 单个监听器异常不能中断其他监听器或 watch。
  }
}

class ListenerGroup {
  constructor() {
    this._listeners = [];
    this._notified = false;
    this._last = [];
  }

  get size() {
    return this._listeners.length;
  }

  /**
   * 注册监听器，返回最近一次快照以及是否已有快照。
   * 已有快照时调用方应立即只回调新监听器，避免重复扇出给旧监听器。
   */
  add(listener) {
    this._listeners.push(listener);
    if (this._notified) {
      return { snapshot: this._last.slice(), hasSnapshot: true };
    }
    return { snapshot: null, hasSnapshot: false };
  }

  /** 按身份移除监听器，返回是否命中。 */
  remove(listener) {
    const index = this._listeners.indexOf(listener);
    if (index < 0) return false;
    this._listeners.splice(index, 1);
    return true;
  }

  /** 快照变化时扇出给全部监听器；相同快照不重复回调。 */
  publish(serviceKey, instances) {
    const snapshot = (instances || []).slice();
    if (this._notified && sameInstances(this._last, snapshot)) return;
    this._last = snapshot;
    this._notified = true;
    for (const listener of this._listeners.slice()) {
      notify(serviceKey, snapshot.slice(), listener);
    }
  }
}

module.exports = {
  sameInstances,
  notify,
  ListenerGroup,
};
