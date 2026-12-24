"""同一服务键上的本地监听器组。

多个客户端可能订阅同一个 service_key。注册中心只建立一份原生订阅 /
watch / 轮询器，事件在这里扇出给全部监听器；退订按监听器身份精确
移除，最后一个监听器移除后由注册中心释放原生资源。
"""
import threading


def same_instances(left, right):
    if left is None or right is None or len(left) != len(right):
        return False
    for a, b in zip(left, right):
        if (a.address() != b.address()
                or float(a.weight) != float(b.weight)
                or (a.transport_type or "") != (b.transport_type or "")):
            return False
    return True


def notify(listener, service_key, instances):
    """单个监听器异常不能中断其他监听器。"""
    try:
        listener(service_key, instances)
    except Exception:
        pass


class ListenerGroup(object):
    def __init__(self):
        self._mu = threading.RLock()
        self._listeners = []
        self._notified = False
        self._last = []

    def add(self, listener):
        """注册监听器，返回 (最近快照, 是否已有快照)。"""
        with self._mu:
            self._listeners.append(listener)
            if self._notified:
                return list(self._last), True
            return None, False

    def remove(self, listener):
        """按身份移除监听器，返回剩余数量。"""
        with self._mu:
            for index, current in enumerate(self._listeners):
                if current is listener:
                    del self._listeners[index]
                    break
            return len(self._listeners)

    def publish(self, service_key, instances):
        """快照变化时扇出给全部监听器；相同快照不重复回调。"""
        with self._mu:
            if self._notified and same_instances(self._last, instances):
                return
            self._last = list(instances)
            self._notified = True
            listeners = list(self._listeners)
        for listener in listeners:
            notify(listener, service_key, list(instances))

    def size(self):
        with self._mu:
            return len(self._listeners)
