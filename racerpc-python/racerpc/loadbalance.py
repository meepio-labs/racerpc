"""Cluster load-balance strategies aligned with Java and Go.

Supported names: random (weighted), roundrobin, leastactive, consistenthash.
Names are case-insensitive. An unknown name falls back to weighted random.
"""
import bisect
import hashlib
import random
import threading


LOAD_BALANCE_RANDOM = "random"
LOAD_BALANCE_ROUND_ROBIN = "roundrobin"
LOAD_BALANCE_LEAST_ACTIVE = "leastactive"
LOAD_BALANCE_CONSISTENT_HASH = "consistenthash"

_CONSISTENT_HASH_REPLICAS = 160


class Endpoint:
    """One discovered instance and its reusable native connection."""

    __slots__ = ("instance", "client")

    def __init__(self, instance, client):
        self.instance = instance
        self.client = client


class Invocation:
    """Fields used by selectors. Arguments matter only for consistent hashing."""

    __slots__ = ("service_key", "method_name", "args")

    def __init__(self, service_key, method_name, args):
        self.service_key = service_key
        self.method_name = method_name
        self.args = args or []

    def hash_key(self):
        parts = [self.method_name]
        for arg in self.args:
            if arg is None:
                parts.append("nil")
                continue
            parts.append(type(arg).__name__)
            try:
                parts.append(arg.SerializeToString(deterministic=True))
            except Exception:
                parts.append(repr(arg).encode("utf-8"))
        return b"|".join(
            part if isinstance(part, bytes) else str(part).encode("utf-8")
            for part in parts)


class LoadBalancer:
    def select_index(self, endpoints, invocation):
        raise NotImplementedError

    def on_call_start(self, endpoint, invocation):
        pass

    def on_call_end(self, endpoint, invocation):
        pass

    def type_name(self):
        raise NotImplementedError


def new_load_balancer(name, logger=None):
    normalized = (name or "").strip().lower() or LOAD_BALANCE_RANDOM
    if normalized == LOAD_BALANCE_RANDOM:
        return RandomLoadBalance()
    if normalized == LOAD_BALANCE_ROUND_ROBIN:
        return RoundRobinLoadBalance()
    if normalized == LOAD_BALANCE_LEAST_ACTIVE:
        return LeastActiveLoadBalance()
    if normalized == LOAD_BALANCE_CONSISTENT_HASH:
        return ConsistentHashLoadBalance()
    if logger is not None:
        try:
            logger.log("warn", "unknown load balance strategy, falling back to random",
                       strategy=name, fallback=LOAD_BALANCE_RANDOM)
        except Exception:
            pass
    return RandomLoadBalance()


class RandomLoadBalance(LoadBalancer):
    def select_index(self, endpoints, invocation):
        return _weighted_random_index(endpoints)

    def type_name(self):
        return LOAD_BALANCE_RANDOM


def _weighted_random_index(endpoints):
    if not endpoints:
        return -1
    if len(endpoints) == 1:
        return 0
    weights = [_weight_of(endpoint.instance) for endpoint in endpoints]
    total = sum(weights)
    if total <= 0 or len(set(weights)) == 1:
        return random.randrange(len(endpoints))
    offset = random.random() * total
    for index, weight in enumerate(weights):
        offset -= weight
        if offset < 0:
            return index
    return len(endpoints) - 1


def _weight_of(instance):
    try:
        return max(0.0, float(instance.weight))
    except (TypeError, ValueError):
        return 0.0


class RoundRobinLoadBalance(LoadBalancer):
    def __init__(self):
        self._mu = threading.Lock()
        self._counters = {}

    def select_index(self, endpoints, invocation):
        if not endpoints:
            return -1
        with self._mu:
            counter = self._counters.get(invocation.service_key, 0)
            self._counters[invocation.service_key] = counter + 1
        return counter % len(endpoints)

    def type_name(self):
        return LOAD_BALANCE_ROUND_ROBIN


class LeastActiveLoadBalance(LoadBalancer):
    """Per-client, per-service/method active-call count; ties use weights."""

    def __init__(self):
        self._mu = threading.Lock()
        self._active = {}

    def select_index(self, endpoints, invocation):
        if not endpoints:
            return -1
        if len(endpoints) == 1:
            return 0
        with self._mu:
            least = None
            candidates = []
            candidate_indices = []
            for index, endpoint in enumerate(endpoints):
                active = self._active.get(self._active_key(endpoint, invocation), 0)
                if least is None or active < least:
                    least = active
                    candidates = [endpoint]
                    candidate_indices = [index]
                elif active == least:
                    candidates.append(endpoint)
                    candidate_indices.append(index)
        selected = _weighted_random_index(candidates)
        return -1 if selected < 0 else candidate_indices[selected]

    def on_call_start(self, endpoint, invocation):
        key = self._active_key(endpoint, invocation)
        with self._mu:
            self._active[key] = self._active.get(key, 0) + 1

    def on_call_end(self, endpoint, invocation):
        key = self._active_key(endpoint, invocation)
        with self._mu:
            value = self._active.get(key, 0) - 1
            if value > 0:
                self._active[key] = value
            else:
                self._active.pop(key, None)

    @staticmethod
    def _active_key(endpoint, invocation):
        return "%s#%s#%s" % (invocation.service_key, invocation.method_name,
                             endpoint.instance.address())

    def type_name(self):
        return LOAD_BALANCE_LEAST_ACTIVE


class _HashRing:
    def __init__(self, endpoints):
        self.weights = {}
        nodes = []
        for endpoint in endpoints:
            address = endpoint.instance.address()
            self.weights[address] = endpoint.instance.weight
            for replica in range(_CONSISTENT_HASH_REPLICAS):
                nodes.append((_hash_key("%s#%d" % (address, replica)), endpoint.instance))
        nodes.sort(key=lambda item: item[0])
        self.hashes = [item[0] for item in nodes]
        self.nodes = [item[1] for item in nodes]

    def matches(self, endpoints):
        if len(endpoints) != len(self.weights):
            return False
        for endpoint in endpoints:
            address = endpoint.instance.address()
            if address not in self.weights or self.weights[address] != endpoint.instance.weight:
                return False
        return True

    def select(self, key):
        if not self.hashes:
            return None
        index = bisect.bisect_left(self.hashes, key)
        if index == len(self.hashes):
            index = 0
        return self.nodes[index].address()


class ConsistentHashLoadBalance(LoadBalancer):
    def __init__(self):
        self._mu = threading.Lock()
        self._rings = {}

    def select_index(self, endpoints, invocation):
        if not endpoints:
            return -1
        if len(endpoints) == 1:
            return 0
        method_key = invocation.service_key + "." + invocation.method_name
        with self._mu:
            ring = self._rings.get(method_key)
            if ring is None or not ring.matches(endpoints):
                ring = _HashRing(endpoints)
                self._rings[method_key] = ring
            selected = ring.select(_hash_key(invocation.hash_key()))
        for index, endpoint in enumerate(endpoints):
            if endpoint.instance.address() == selected:
                return index
        return -1

    def type_name(self):
        return LOAD_BALANCE_CONSISTENT_HASH


def _hash_key(value):
    if isinstance(value, str):
        value = value.encode("utf-8")
    digest = hashlib.md5(value).digest()
    return int.from_bytes(digest[:4], "little")
