"""Registry-backed cluster client: discovery, selection, and failover.

Aligned with the Go ClusterClient. The default strategy is weighted random,
matching Java. Retries are opt-in and only apply to idempotent calls.
"""
import threading

from . import client as cli_mod
from .loadbalance import Endpoint, Invocation, new_load_balancer
from .logging import default_logger
from .registry import SubscribeOptions, AP


class ClusterClient:
    def __init__(self, registry, *, heartbeat_interval=cli_mod.DEFAULT_HEARTBEAT_INTERVAL,
                 heartbeat_timeout=cli_mod.DEFAULT_HEARTBEAT_TIMEOUT,
                 dial_timeout=3.0, tls_config=None, logger=None,
                 load_balance="random", retries=0, idempotent=False,
                 write_timeout=cli_mod.DEFAULT_WRITE_TIMEOUT,
                 stream_recv_queue=cli_mod.DEFAULT_STREAM_RECV_QUEUE):
        self._registry = registry
        self._heartbeat_interval = heartbeat_interval
        self._heartbeat_timeout = heartbeat_timeout
        self._dial_timeout = dial_timeout
        self._write_timeout = write_timeout
        self._stream_recv_queue = stream_recv_queue
        self._tls_config = tls_config
        self._logger = logger if logger is not None else default_logger()
        self._balancer = new_load_balancer(load_balance, self._logger)
        self._retries = max(0, int(retries))
        self._idempotent = bool(idempotent)
        self._mu = threading.RLock()
        self._pools = {}        # service_key -> list[Endpoint]
        self._instances = {}    # service_key -> list[InstanceInfo]
        self._subscriptions = []  # [(service_key, listener)]，close 时逐个精确退订
        self._closed = False

    def subscribe(self, service_key):
        if self._closed:
            raise RuntimeError("cluster client closed")
        listener = lambda svc, insts: self._on_instances(svc, insts)
        with self._mu:
            if any(key == service_key for key, _ in self._subscriptions):
                return
            self._subscriptions.append((service_key, listener))
        try:
            result = self._registry.subscribe(
                service_key, SubscribeOptions(consistency_level=AP),
                listener)
        except Exception:
            with self._mu:
                self._subscriptions = [
                    entry for entry in self._subscriptions if entry[1] is not listener]
            raise
        with self._mu:
            closed = self._closed
        if closed:
            # 订阅建立期间 close 已摘除并尝试退订本监听器；此时再精确移除一次，
            # 避免监听器在 close 之后才注册成功而泄漏。
            precise = getattr(self._registry, "unsubscribe_listener", None)
            if callable(precise):
                precise(service_key, listener)
            else:
                self._registry.unsubscribe(service_key)
            raise RuntimeError("cluster client closed")
        return result

    def _on_instances(self, service_key, insts):
        with self._mu:
            if self._closed:
                # 关闭后仍可能收到在途推送：直接丢弃，避免重新建连泄漏连接。
                return
            insts = [i for i in insts if not i.transport_type or i.transport_type == "native"]
            old = self._pools.get(service_key, [])
            new_addr_set = {i.address() for i in insts}
            existing = {}
            for endpoint in old:
                address = endpoint.instance.address()
                if address not in new_addr_set:
                    try:
                        endpoint.client.close()
                    except Exception:
                        pass
                else:
                    existing[address] = endpoint.client
            new_pool = []
            for instance in insts:
                client = existing.get(instance.address())
                if client is None:
                    try:
                        client = cli_mod.Client(
                            (instance.host, instance.port), auto_reconnect=True,
                            dial_timeout=self._dial_timeout, logger=self._logger,
                            heartbeat_interval=self._heartbeat_interval,
                            heartbeat_timeout=self._heartbeat_timeout,
                            tls_config=self._tls_config,
                            write_timeout=self._write_timeout,
                            stream_recv_queue=self._stream_recv_queue)
                    except Exception:
                        continue
                new_pool.append(Endpoint(instance, client))
            self._pools[service_key] = new_pool
            self._instances[service_key] = list(insts)

    def call(self, service_key, method_name, args, out=None, retries=None, idempotent=None):
        """Invoke one logical call. Retries apply only when idempotent=True."""
        if self._closed:
            raise RuntimeError("cluster client closed")
        with self._mu:
            pool = list(self._pools.get(service_key, []))
        if not pool:
            raise RuntimeError("no available instance for %s" % service_key)

        max_retries = self._retries if retries is None else max(0, int(retries))
        is_idempotent = self._idempotent if idempotent is None else bool(idempotent)
        if not is_idempotent:
            max_retries = 0
        invocation = Invocation(service_key, method_name, args)
        attempted = set()
        last_error = None
        for attempt in range(max_retries + 1):
            if len(attempted) >= len(pool):
                attempted.clear()
            candidates = [endpoint for endpoint in pool
                          if endpoint.instance.address() not in attempted]
            index = self._balancer.select_index(candidates, invocation)
            if index < 0 or index >= len(candidates):
                if last_error is not None:
                    raise last_error
                raise RuntimeError("no available instance for %s" % service_key)
            endpoint = candidates[index]
            attempted.add(endpoint.instance.address())
            self._balancer.on_call_start(endpoint, invocation)
            try:
                return endpoint.client.call(service_key, method_name, args, out)
            except Exception as exc:
                last_error = exc
                if attempt == max_retries or not _is_retryable(exc):
                    raise
            finally:
                self._balancer.on_call_end(endpoint, invocation)
        raise last_error

    def close(self):
        with self._mu:
            self._closed = True
            subscriptions, self._subscriptions = self._subscriptions, []
        for service_key, listener in subscriptions:
            try:
                precise = getattr(self._registry, "unsubscribe_listener", None)
                if callable(precise):
                    precise(service_key, listener)
                else:
                    self._registry.unsubscribe(service_key)
            except Exception:
                pass
        with self._mu:
            for pool in self._pools.values():
                for endpoint in pool:
                    try:
                        endpoint.client.close()
                    except Exception:
                        pass
            self._pools.clear()


def _is_retryable(error):
    if isinstance(error, TimeoutError):
        return True
    return isinstance(error, cli_mod.RpcError) and error.code in ("NETWORK", "TIMEOUT")
