"""ZooKeeper Registry 适配，惰性导入 kazoo。

与 Java racerpc-registry-zookeeper / Go ZooKeeperRegistry 语义对齐：

* 路径布局 <basePath>/<base64url(serviceKey)>/<host>_<port>-<10 位序号>；
* Provider 节点使用 EPHEMERAL | SEQUENTIAL，会话断开后由 ZooKeeper 清理；
* 会话过期后重建会话、重新注册全部实例并重挂子节点 watch；
* 订阅使用一次性子节点 watch，事件到达后重新挂载，列表变化才回调；
* list 在会话不可用或读取失败时回退最近一次缓存。

配置项（extra）：basePath / sessionTimeoutMs / connectionTimeoutMs。
"""
import base64
import json
import threading

from .base import Registry, RegistryFactory, InstanceInfo
from .listeners import ListenerGroup, notify

try:  # kazoo 是可选依赖，未安装时包仍可导入，构造 ZooKeeperRegistry 才报错
    from kazoo.client import KazooClient, KazooState
    from kazoo.exceptions import NoNodeError
    KAZOO_IMPORT_ERROR = None
except ImportError as exc:  # pragma: no cover - 取决于运行环境是否装了 kazoo
    KazooClient = None
    KazooState = None
    NoNodeError = None
    KAZOO_IMPORT_ERROR = exc

DEFAULT_BASE_PATH = "/racerpc"
DEFAULT_SESSION_TIMEOUT_MS = 30000
DEFAULT_CONNECTION_TIMEOUT_MS = 15000
SDK_REQUIREMENT = "kazoo>=2.9"
SDK_HINT = 'pip install "%s"' % SDK_REQUIREMENT


def _extra(config, key):
    return ((config.extra or {}).get(key) or "").strip()


def _millis_extra(config, key, fallback):
    raw = _extra(config, key)
    if not raw:
        return fallback
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError("invalid %s: %s" % (key, raw)) from exc
    if value <= 0:
        raise ValueError("invalid %s: %s" % (key, raw))
    return value


def _servers(address):
    return [part.strip() for part in (address or "").split(",") if part.strip()]


def _normalize_path(value):
    path = (value or "").strip()
    if not path.startswith("/"):
        path = "/" + path
    while len(path) > 1 and path.endswith("/"):
        path = path[:-1]
    return path


def base_path(config):
    """解析注册根路径，与 Java / Go 一致：extra.basePath 优先，namespace 追加。"""
    configured = _extra(config, "basePath")
    if configured:
        return _normalize_path(configured)
    namespace = (config.namespace or "").strip().strip("/")
    if not namespace:
        return DEFAULT_BASE_PATH
    return _normalize_path(DEFAULT_BASE_PATH + "/" + namespace.replace("/", "-"))


def _node_char(char):
    return ("a" <= char <= "z" or "A" <= char <= "Z" or "0" <= char <= "9"
            or char in "_.-")


def node_prefix(instance):
    """节点名前缀 host_port，非安全字符替换成下划线。"""
    raw = "%s_%d" % (instance.host, instance.port)
    return "".join(char if _node_char(char) else "_" for char in raw)


def _weight(value):
    try:
        weight = float(value)
    except (TypeError, ValueError):
        return 1.0
    return weight if weight > 0 else 1.0


def instance_payload(instance):
    """节点数据，字段名与 Java InstanceData / Go zookeeperInstanceData 一致。"""
    return {
        "host": instance.host,
        "port": instance.port,
        "weight": _weight(instance.weight),
        "transportType": instance.transport_type or "",
        "metadata": instance.metadata or {},
    }


def decode_instance(service_key, payload):
    """解析节点数据，非法数据返回 None，不阻断整次查询。"""
    if not payload:
        return None
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    host = str(data.get("host") or "").strip()
    try:
        port = int(data.get("port") or 0)
    except (TypeError, ValueError):
        return None
    if not host or port <= 0:
        return None
    metadata = data.get("metadata")
    if not isinstance(metadata, dict):
        metadata = {}
    return InstanceInfo(
        service_key=service_key,
        host=host,
        port=port,
        transport_type=str(data.get("transportType") or ""),
        weight=_weight(data.get("weight")),
        metadata={str(key): str(value) for key, value in metadata.items()})


def _dedupe_and_sort(instances):
    out = []
    seen = set()
    for instance in sorted(instances, key=lambda item: item.address()):
        if instance.address() in seen:
            continue
        seen.add(instance.address())
        out.append(instance)
    return out


def _instance_key(instance):
    return instance.service_key + "@" + instance.address()


def _validate(instance):
    if not (instance.service_key or "").strip():
        raise ValueError("zookeeper instance service_key required")
    if not (instance.host or "").strip() or instance.port <= 0:
        raise ValueError("zookeeper instance host and port required")


class _ServiceWatcher(object):
    """单个 serviceKey 的子节点 watch，事件到达后重新挂载并扇出给本地监听器。"""

    def __init__(self, registry, service_key):
        self._registry = registry
        self._service_key = service_key
        self._path = registry.service_path(service_key)
        self.group = ListenerGroup()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="racerpc-zk-watch", daemon=True)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._wake.set()

    def touch(self):
        """会话恢复后重新挂载 watch。"""
        self._wake.set()

    def _run(self):
        self.refresh()
        while True:
            self._wake.wait()
            if self._stop.is_set():
                return
            self._wake.clear()
            self.refresh()

    def _on_event(self, event):
        # kazoo 的 watch 是一次性的：回调里只唤醒刷新线程，由它重新挂载。
        self.touch()

    def refresh(self):
        if self._stop.is_set():
            return
        client = self._registry._client
        try:
            children = client.get_children(self._path, watch=self._on_event)
        except NoNodeError:
            # 服务路径被清空后重新创建，再挂一次 watch。
            try:
                self._registry._ensure_path(self._path)
                children = client.get_children(self._path, watch=self._on_event)
            except Exception:
                self._fallback_to_cache()
                return
        except Exception:
            self._fallback_to_cache()
            return
        instances = self._registry._read_instances(self._service_key, children)
        self._registry._store_cache(self._service_key, instances)
        self._notify(instances)

    def _fallback_to_cache(self):
        found, cached = self._registry._lookup_cache(self._service_key)
        if not found:
            return
        self._notify(cached)

    def _notify(self, instances):
        if self._stop.is_set():
            return
        # 首次回调即使为空列表也要通知，调用方据此建立空视图。
        self.group.publish(self._service_key, instances)


class ZooKeeperRegistry(Registry):
    def __init__(self, config):
        if KazooClient is None:
            raise RuntimeError("ZooKeeperRegistry requires kazoo, run: %s" % SDK_HINT)
        address = (config.address or "").strip()
        servers = _servers(address)
        if not servers:
            raise ValueError("zookeeper address required")
        self.address = address
        self.base_path = base_path(config)
        self._session_timeout = _millis_extra(
            config, "sessionTimeoutMs", DEFAULT_SESSION_TIMEOUT_MS) / 1000.0
        self._connection_timeout = _millis_extra(
            config, "connectionTimeoutMs", DEFAULT_CONNECTION_TIMEOUT_MS) / 1000.0
        self._client = KazooClient(hosts=",".join(servers), timeout=self._session_timeout)
        self._cache = {}
        self._watchers = {}
        self._registered = {}
        self._registered_paths = {}
        self._needs_reregister = set()
        self._session_lost = False
        self._mu = threading.RLock()
        # 串行化订阅/退订，避免同一服务键并发创建多个 watch。
        self._sub_mu = threading.Lock()
        # 串行化注册/注销，避免同一实例并发创建出多个临时节点。
        self._registration_mu = threading.Lock()
        # 会话恢复后的重注册与重挂 watch 串行执行。
        self._maintenance_mu = threading.Lock()
        self.closed = False
        self._client.add_listener(self._on_state)
        try:
            self._client.start(timeout=self._connection_timeout)
        except Exception as exc:
            self._client.stop()
            self._client.close()
            raise RuntimeError(
                "connect zookeeper %s failed: %s" % (address, exc)) from exc

    # ---- Registry SPI -------------------------------------------------

    def register(self, instance, opts=None):
        # ZooKeeper 只提供临时节点语义，opts 保留给 SPI 一致，不改变节点类型。
        _validate(instance)
        key = _instance_key(instance)
        with self._registration_mu:
            with self._mu:
                previous = self._registered_paths.pop(key, None)
            self._delete_quietly(previous)
            path = self._create_ephemeral(instance)
            with self._mu:
                self._registered[key] = instance
                self._registered_paths[key] = path
                self._needs_reregister.discard(key)

    def unregister(self, instance):
        _validate(instance)
        key = _instance_key(instance)
        with self._mu:
            path = self._registered_paths.pop(key, None)
            self._registered.pop(key, None)
            self._needs_reregister.discard(key)
        if path:
            self._delete_quietly(path)
            return
        self._delete_matching(instance)

    def subscribe(self, service_key, opts, listener):
        if not (service_key or "").strip():
            raise ValueError("zookeeper subscribe service_key required")
        if listener is None:
            raise ValueError("zookeeper subscribe listener required")
        with self._sub_mu:
            with self._mu:
                if self.closed:
                    raise RuntimeError("zookeeper registry closed")
                watcher = self._watchers.get(service_key)
                created = watcher is None
                if created:
                    watcher = _ServiceWatcher(self, service_key)
                    self._watchers[service_key] = watcher
                snapshot, has_snapshot = watcher.group.add(listener)
            if created:
                try:
                    self._ensure_path(self.service_path(service_key))
                except Exception:
                    with self._mu:
                        if self._watchers.get(service_key) is watcher:
                            self._watchers.pop(service_key, None)
                    watcher.stop()
                    raise
                watcher.start()
            elif has_snapshot:
                notify(listener, service_key, snapshot)

    def unsubscribe(self, service_key):
        with self._sub_mu:
            with self._mu:
                watcher = self._watchers.pop(service_key, None)
            if watcher is not None:
                watcher.stop()

    def unsubscribe_listener(self, service_key, listener):
        with self._sub_mu:
            with self._mu:
                watcher = self._watchers.get(service_key)
                if watcher is None:
                    return
                if watcher.group.remove(listener) > 0:
                    return
                self._watchers.pop(service_key, None)
            watcher.stop()

    def list(self, service_key):
        if not (service_key or "").strip():
            raise ValueError("zookeeper list service_key required")
        if not self._client.connected:
            return self._cached(service_key)
        try:
            children = self._client.get_children(self.service_path(service_key))
        except NoNodeError:
            instances = []
        except Exception:
            return self._cached(service_key)
        else:
            instances = self._read_instances(service_key, children)
        self._store_cache(service_key, instances)
        return list(instances)

    def close(self):
        with self._mu:
            if self.closed:
                return
            self.closed = True
            watchers = list(self._watchers.values())
            self._watchers = {}
            self._registered = {}
            self._registered_paths = {}
            self._needs_reregister = set()
        for watcher in watchers:
            watcher.stop()
        # 关闭会话，ZooKeeper 负责清理临时节点。
        self._client.stop()
        self._client.close()

    # ---- 内部实现 ------------------------------------------------------

    def service_path(self, service_key):
        encoded = base64.urlsafe_b64encode(
            service_key.encode("utf-8")).decode("ascii").rstrip("=")
        return self.base_path + "/" + encoded

    def _require_session(self):
        with self._mu:
            if self.closed:
                raise RuntimeError("zookeeper registry closed")
        if not self._client.connected:
            raise RuntimeError("zookeeper session not established: %s" % self.address)

    def _ensure_path(self, path):
        self._client.ensure_path(path)

    def _create_ephemeral(self, instance):
        self._require_session()
        service_path = self.service_path(instance.service_key)
        self._ensure_path(service_path)
        payload = json.dumps(instance_payload(instance)).encode("utf-8")
        node = service_path + "/" + node_prefix(instance) + "-"
        return self._client.create(
            node, payload, makepath=True, ephemeral=True, sequence=True)

    def _delete_quietly(self, path):
        if not path:
            return
        try:
            self._client.delete(path)
        except Exception:
            pass

    def _delete_matching(self, instance):
        self._require_session()
        service_path = self.service_path(instance.service_key)
        try:
            children = self._client.get_children(service_path)
        except NoNodeError:
            return
        for name in children:
            child_path = service_path + "/" + name
            found = self._read_instance(instance.service_key, child_path)
            if found is None:
                continue
            if found.host == instance.host and found.port == instance.port:
                self._delete_quietly(child_path)

    def _read_instances(self, service_key, children):
        service_path = self.service_path(service_key)
        instances = []
        for name in children:
            instance = self._read_instance(service_key, service_path + "/" + name)
            if instance is not None:
                instances.append(instance)
        return _dedupe_and_sort(instances)

    def _read_instance(self, service_key, path):
        try:
            data, _stat = self._client.get(path)
        except Exception:
            return None
        return decode_instance(service_key, data)

    def _remove_watcher(self, watcher):
        with self._mu:
            if self._watchers.get(watcher._service_key) is watcher:
                self._watchers.pop(watcher._service_key, None)
        watcher.stop()

    def _store_cache(self, service_key, instances):
        with self._mu:
            self._cache[service_key] = list(instances)

    def _lookup_cache(self, service_key):
        with self._mu:
            if service_key in self._cache:
                return True, list(self._cache[service_key])
        return False, []

    def _cached(self, service_key):
        _found, cached = self._lookup_cache(service_key)
        return cached

    # ---- 会话恢复 ------------------------------------------------------

    def _on_state(self, state):
        if state == KazooState.LOST:
            self._on_session_lost()
        elif state == KazooState.CONNECTED:
            self._on_session_ready()

    def _on_session_lost(self):
        # 会话过期后临时节点已被服务端删除，本地记录的节点路径全部失效。
        with self._mu:
            if self.closed:
                return
            self._session_lost = True
            self._registered_paths = {}
            self._needs_reregister.update(self._registered)

    def _on_session_ready(self):
        with self._mu:
            # 上次恢复没做完（会话又断）时 needs_reregister 仍非空，这里一并重试。
            reconnect = self._session_lost or bool(self._needs_reregister)
            if reconnect:
                self._session_lost = False
        if not reconnect:
            return
        threading.Thread(
            target=self._restore_session, name="racerpc-zk-recover", daemon=True).start()

    def _restore_session(self):
        with self._maintenance_mu:
            self._reregister_all()
            self._refresh_watches()

    def _reregister_all(self):
        with self._mu:
            pending = [(key, self._registered[key])
                       for key in self._needs_reregister if key in self._registered]
        for key, instance in pending:
            with self._mu:
                if self.closed:
                    return
            with self._registration_mu:
                try:
                    path = self._create_ephemeral(instance)
                except Exception:
                    # 会话又断了就保留待注册标记，并标记待恢复，等下一次会话重建后重试。
                    with self._mu:
                        self._session_lost = True
                    continue
                with self._mu:
                    self._registered_paths[key] = path
                    self._needs_reregister.discard(key)
        # 实例在此期间已被注销的 key 直接丢弃，避免重连后重复注册。
        with self._mu:
            self._needs_reregister = {
                key for key in self._needs_reregister if key in self._registered}

    def _refresh_watches(self):
        with self._mu:
            watchers = list(self._watchers.values())
        for watcher in watchers:
            watcher.touch()


class ZooKeeperRegistryFactory(RegistryFactory):
    def create(self, config):
        return ZooKeeperRegistry(config)

    def type(self):
        return "zookeeper"

