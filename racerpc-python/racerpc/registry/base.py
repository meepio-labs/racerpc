"""Registry SPI 接口与数据类。"""
from abc import ABC, abstractmethod


class ConsistencyLevel:
    AP = 1  # 可用性优先，临时实例
    CP = 2  # 强一致，持久实例


AP = ConsistencyLevel.AP
CP = ConsistencyLevel.CP


class InstanceInfo:
    def __init__(self, service_key="", host="", port=0, transport_type="",
                 weight=1.0, metadata=None):
        self.service_key = service_key
        self.host = host
        self.port = port
        self.transport_type = transport_type
        self.weight = weight
        self.metadata = metadata or {}

    def address(self):
        return "%s:%d" % (self.host, self.port)

    def __repr__(self):
        return "Instance(%s@%s, w=%s, t=%s)" % (
            self.service_key, self.address(), self.weight, self.transport_type)


class RegisterOptions:
    def __init__(self, consistency_level=AP, ephemeral=True):
        self.consistency_level = consistency_level
        self.ephemeral = ephemeral


def default_register_options():
    return RegisterOptions(consistency_level=AP, ephemeral=True)


class SubscribeOptions:
    def __init__(self, consistency_level=AP):
        self.consistency_level = consistency_level


class RegistryConfig:
    def __init__(self, type="", address="", namespace="",
                 username="", password="", extra=None):
        self.type = type
        self.address = address
        self.namespace = namespace
        self.username = username
        self.password = password
        self.extra = extra or {}


# NotifyListener: Callable[[str, List[InstanceInfo]], None]
class Registry(ABC):
    @abstractmethod
    def register(self, instance, opts=None):
        pass

    @abstractmethod
    def unregister(self, instance):
        pass

    @abstractmethod
    def subscribe(self, service_key, opts, listener):
        pass

    @abstractmethod
    def unsubscribe(self, service_key):
        pass

    def unsubscribe_listener(self, service_key, listener):
        """只退订指定监听器；旧实现默认退化为整键退订。"""
        self.unsubscribe(service_key)

    @abstractmethod
    def list(self, service_key):
        pass

    @abstractmethod
    def close(self):
        pass


class RegistryFactory(ABC):
    @abstractmethod
    def create(self, config):
        pass

    @abstractmethod
    def type(self):
        pass
