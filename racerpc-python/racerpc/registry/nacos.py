"""Nacos Registry 适配，惰性导入 nacos-sdk-python（2.x）。

与 Java NacosRegistry / Go NacosRegistry 语义对齐：AP 临时实例 / CP 持久实例，
list 失败兜底缓存；group / cluster 默认值与 Nacos 一致。

SDK 版本要求：nacos-sdk-python < 3。3.x 换成了 asyncio 风格的 v2 包，
不提供同步的 NacosClient，本适配器无法在其上工作。
"""
import threading
import uuid

from .base import (
    Registry, RegistryFactory, InstanceInfo, RegisterOptions, CP,
)

DEFAULT_GROUP = "DEFAULT_GROUP"
DEFAULT_CLUSTER = "DEFAULT"
SDK_REQUIREMENT = "nacos-sdk-python<3"
SDK_HINT = 'pip install "%s"' % SDK_REQUIREMENT


def _normalize(value, fallback):
    value = (value or "").strip()
    return value or fallback


def _field(instance, name, fallback=None):
    """Nacos 返回的实例可能是 dict，也可能是 SDK 的 model 对象。"""
    if isinstance(instance, dict):
        return instance.get(name, fallback)
    return getattr(instance, name, fallback)


def group_from_config(config):
    extra = config.extra or {}
    return _normalize(extra.get("group") or extra.get("groupName"), DEFAULT_GROUP)


def cluster_from_config(config):
    extra = config.extra or {}
    return _normalize(extra.get("cluster") or extra.get("clusterName"), DEFAULT_CLUSTER)


def create_nacos_client(config):
    """从 RegistryConfig 创建 nacos-sdk-python 的 NacosClient。"""
    if not (config.address or "").strip():
        raise ValueError("nacos address required")
    try:
        from nacos import NacosClient
    except ImportError as exc:
        raise RuntimeError(
            "NacosRegistry requires %s; %s" % (SDK_REQUIREMENT, SDK_HINT)) from exc

    extra = config.extra or {}
    kwargs = {}
    if config.namespace:
        kwargs["namespace"] = config.namespace
    if config.username:
        kwargs["username"] = config.username
    if config.password:
        kwargs["password"] = config.password
    for key in ("ak", "sk", "endpoint", "log_level", "log_rotation_backup_count"):
        if extra.get(key):
            kwargs[key] = extra[key]
    log_dir = extra.get("logDir") or extra.get("log_dir")
    if log_dir:
        kwargs["logDir"] = log_dir
    return NacosClient(config.address.strip(), **kwargs)


class _EventListener(object):
    """nacos-sdk-python 2.x 要求监听器带 listener_name 和 launch(event, instance)。"""

    def __init__(self, listener_name, on_event):
        self.listener_name = listener_name
        self._on_event = on_event

    def launch(self, event, *args, **kwargs):
        self._on_event(event, *args, **kwargs)


class NacosRegistry(Registry):
    def __init__(self, naming, group_name=None, cluster_name=None, owns_client=False):
        """naming: nacos-sdk 的 NamingClient 实例，由调用方创建后注入。"""
        if naming is None:
            raise ValueError("naming client required")
        self._naming = naming
        self._group_name = _normalize(group_name, DEFAULT_GROUP)
        self._cluster_name = _normalize(cluster_name, DEFAULT_CLUSTER)
        self._owns_client = owns_client
        self._cache = {}       # service_key -> list[InstanceInfo]
        self._listeners = {}   # service_key -> (listener_name, _EventListener)
        self._ephemeral = {}   # service_key@host:port -> bool
        self._mu = threading.RLock()

    def register(self, instance, opts=None):
        if opts is None:
            opts = RegisterOptions()
        ephemeral = opts.consistency_level != CP
        meta = dict(instance.metadata or {})
        if instance.transport_type:
            meta["transportType"] = instance.transport_type
        self._naming.add_naming_instance(
            instance.service_key, instance.host, instance.port,
            cluster_name=self._cluster_name,
            weight=instance.weight,
            metadata=meta,
            enable=True,
            ephemeral=ephemeral,
            group_name=self._group_name)
        with self._mu:
            self._ephemeral[self._instance_key(instance)] = ephemeral

    def unregister(self, instance):
        with self._mu:
            ephemeral = self._ephemeral.get(self._instance_key(instance), True)
        self._naming.remove_naming_instance(
            instance.service_key, instance.host, instance.port,
            cluster_name=self._cluster_name,
            group_name=self._group_name,
            ephemeral=ephemeral)
        with self._mu:
            self._cache.pop(instance.service_key, None)
            self._ephemeral.pop(self._instance_key(instance), None)

    def subscribe(self, service_key, opts, listener):
        listener_name = "racerpc-%s" % uuid.uuid4().hex

        def _on_event(event, instance):
            # SDK 只给出单实例的 ADDED/MODIFIED/DELETED 事件，这里统一重拉全量，
            # 保证上层拿到的是完整列表，与 StaticRegistry 的通知语义一致。
            try:
                infos = self._fetch(service_key)
            except Exception:
                return
            with self._mu:
                self._cache[service_key] = infos
            listener(service_key, infos)

        event_listener = _EventListener(listener_name, _on_event)
        self._naming.subscribe(
            event_listener, 7, service_key,
            clusters=self._cluster_name,
            group_name=self._group_name,
            healthy_only=True)
        with self._mu:
            self._listeners[service_key] = (listener_name, event_listener)

    def unsubscribe(self, service_key):
        with self._mu:
            entry = self._listeners.pop(service_key, None)
        if entry is None:
            return
        try:
            # 2.x 的 unsubscribe 只接受 (service_name, listener_name)。
            self._naming.unsubscribe(service_key, entry[0])
        except Exception:
            # 反订阅失败不应阻断本地资源释放。
            pass

    def list(self, service_key):
        try:
            infos = self._fetch(service_key)
        except RuntimeError:
            # SDK 版本不匹配属于配置错误，不能静默降级成空列表。
            raise
        except Exception:
            with self._mu:
                cached = self._cache.get(service_key)
            return list(cached) if cached is not None else []
        with self._mu:
            self._cache[service_key] = infos
        return infos

    def close(self):
        with self._mu:
            listeners = list(self._listeners.items())
            self._listeners.clear()
            self._cache.clear()
            self._ephemeral.clear()
        for service_key, (listener_name, _) in listeners:
            try:
                self._naming.unsubscribe(service_key, listener_name)
            except Exception:
                pass
        if self._owns_client:
            # 2.x 没有 close()，停掉订阅定时器即释放后台线程。
            for method_name in ("stop_subscribe", "close"):
                method = getattr(self._naming, method_name, None)
                if method is None:
                    continue
                try:
                    method()
                except Exception:
                    pass

    def _fetch(self, service_key):
        lister = getattr(self._naming, "list_naming_instance", None)
        if lister is None:
            raise RuntimeError(
                "nacos naming client has no list_naming_instance; "
                "NacosRegistry requires %s (%s)" % (SDK_REQUIREMENT, SDK_HINT))
        response = lister(
            service_key,
            clusters=self._cluster_name,
            group_name=self._group_name,
            healthy_only=True)
        return self._convert(response, service_key)

    @staticmethod
    def _instance_key(instance):
        return "%s@%s:%s" % (instance.service_key, instance.host, instance.port)

    @staticmethod
    def _convert(response, service_key):
        if isinstance(response, dict):
            raw = response.get("hosts") or []
        elif isinstance(response, (list, tuple)):
            raw = response
        else:
            raw = []
        out = []
        for ins in raw:
            meta = _field(ins, "metadata") or {}
            try:
                weight = float(_field(ins, "weight", 1.0))
            except (TypeError, ValueError):
                weight = 1.0
            info = InstanceInfo(
                service_key=service_key,
                host=_field(ins, "ip", "") or "",
                port=int(_field(ins, "port", 0) or 0),
                weight=weight,
                metadata=dict(meta),
            )
            info.transport_type = meta.get("transportType", "")
            out.append(info)
        return out


class NacosRegistryFactory(RegistryFactory):
    def __init__(self, client_factory=None):
        self._client_factory = client_factory or create_nacos_client

    def create(self, config):
        naming = self._client_factory(config)
        return NacosRegistry(
            naming,
            group_name=group_from_config(config),
            cluster_name=cluster_from_config(config),
            owns_client=True)

    def type(self):
        return "nacos"

