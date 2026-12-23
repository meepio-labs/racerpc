"""Nacos Registry 适配，惰性导入 nacos-sdk（缺失时 import 报错）。
与 Java NacosRegistry / Go NacosRegistry 语义对齐：AP 临时实例 / CP 持久实例，list 失败兜底缓存。
"""
from .base import (
    Registry, InstanceInfo, RegisterOptions, SubscribeOptions, AP, CP,
)


class NacosRegistry(Registry):
    def __init__(self, naming):
        """naming: nacos-sdk 的 NamingClient 实例，由调用方创建后注入。"""
        if naming is None:
            raise ValueError("naming client required")
        self._naming = naming
        self._cache = {}       # service_key -> list[InstanceInfo]
        self._listeners = {}   # service_key -> listener
        self._mu = __import__("threading").RLock()

    def register(self, instance, opts=None):
        if opts is None:
            opts = RegisterOptions()
        ephemeral = opts.consistency_level != CP
        meta = dict(instance.metadata or {})
        if instance.transport_type:
            meta["transportType"] = instance.transport_type
        self._naming.add_naming_instance(
            instance.service_key, instance.host, instance.port,
            weight=instance.weight, metadata=meta, enable=True,
            ephemeral=ephemeral)

    def unregister(self, instance):
        self._naming.remove_naming_instance(
            instance.service_key, instance.host, instance.port)
        with self._mu:
            self._cache.pop(instance.service_key, None)

    def subscribe(self, service_key, opts, listener):
        def _cb(service_name, group_name, clusters):
            try:
                insts = self._naming.list_instances(service_name, group_name, clusters)
            except Exception:
                return
            infos = self._convert(insts, service_key)
            with self._mu:
                self._cache[service_key] = infos
            listener(service_key, infos)
        self._naming.subscribe(service_key, _cb)
        with self._mu:
            self._listeners[service_key] = listener

    def unsubscribe(self, service_key):
        with self._mu:
            self._listeners.pop(service_key, None)
        # nacos-sdk 的反订阅由具体集成处理

    def list(self, service_key):
        try:
            insts = self._naming.list_instances(service_key)
            infos = self._convert(insts, service_key)
            with self._mu:
                self._cache[service_key] = infos
            return infos
        except Exception:
            with self._mu:
                cached = self._cache.get(service_key)
            return cached if cached is not None else []

    def close(self):
        with self._mu:
            self._cache.clear()
            self._listeners.clear()

    @staticmethod
    def _convert(insts, service_key):
        out = []
        for ins in insts or []:
            meta = getattr(ins, "metadata", None) or {}
            info = InstanceInfo(
                service_key=service_key,
                host=getattr(ins, "ip", ""),
                port=int(getattr(ins, "port", 0)),
                weight=float(getattr(ins, "weight", 1.0)),
                metadata=dict(meta),
            )
            info.transport_type = meta.get("transportType", "")
            out.append(info)
        return out
