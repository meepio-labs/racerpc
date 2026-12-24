"""注册中心 SPI，与 Java racerpc-registry-api / Go registry 语义对齐。

接口：Registry / RegistryFactory
实现：StaticRegistry（进程内，联调用）、NacosRegistry（惰性导入 nacos-sdk）、
      ConsulRegistry（Agent HTTP API，标准库实现）、
      ZooKeeperRegistry（惰性导入 kazoo）
"""
from .base import (
    ConsistencyLevel,
    AP,
    CP,
    InstanceInfo,
    RegisterOptions,
    SubscribeOptions,
    RegistryConfig,
    default_register_options,
    Registry,
    RegistryFactory,
)
from .static import StaticRegistry
from .nacos import NacosRegistry, NacosRegistryFactory, create_nacos_client
from .consul import ConsulRegistry, ConsulRegistryFactory
from .zookeeper import ZooKeeperRegistry, ZooKeeperRegistryFactory

__all__ = [
    "ConsistencyLevel",
    "AP",
    "CP",
    "InstanceInfo",
    "RegisterOptions",
    "SubscribeOptions",
    "RegistryConfig",
    "default_register_options",
    "Registry",
    "RegistryFactory",
    "StaticRegistry",
    "NacosRegistry",
    "NacosRegistryFactory",
    "create_nacos_client",
    "ConsulRegistry",
    "ConsulRegistryFactory",
    "ZooKeeperRegistry",
    "ZooKeeperRegistryFactory",
]
