"""Consul Registry 适配，直接走 Agent HTTP API，只用标准库。

与 Java racerpc-registry-consul / Go ConsulRegistry 语义对齐：临时实例附带
TTL check 并按 TTL/3 续约；subscribe 按 pollIntervalMs 轮询健康接口，列表
变化才回调；list 失败回退最近一次缓存。

配置项（extra）：token / ttlSeconds / pollIntervalMs / connectTimeoutMs /
readTimeoutMs。username、password 以 HTTP Basic 发送。
"""
import base64
import hashlib
import http.client
import json
import threading
import urllib.parse

from .base import (
    Registry, RegistryFactory, InstanceInfo, RegisterOptions,
)

DEFAULT_TTL_SECONDS = 30
DEFAULT_POLL_INTERVAL_MS = 5000
MIN_POLL_INTERVAL_MS = 200
DEFAULT_CONNECT_TIMEOUT_MS = 2000
DEFAULT_READ_TIMEOUT_MS = 3000


def _extra(config, key):
    return ((config.extra or {}).get(key) or "").strip()


def _int_extra(config, key, fallback):
    raw = _extra(config, key)
    if not raw:
        return fallback
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError("invalid %s: %s" % (key, raw)) from exc


def _normalize_base_url(address):
    value = (address or "").strip()
    if not value.startswith("http://") and not value.startswith("https://"):
        value = "http://" + value
    return value.rstrip("/")


def _weight_of(weight):
    try:
        value = int(round(float(weight)))
    except (TypeError, ValueError):
        return 1
    return value if value >= 1 else 1


def _sanitize(value):
    out = []
    for char in value:
        if char.isalnum() or char in "_.-":
            out.append(char)
        else:
            out.append("_")
    return "".join(out)


def _metadata(instance):
    meta = {
        "serviceKey": instance.service_key,
        "weight": ("%g" % float(instance.weight)),
    }
    if instance.transport_type:
        meta["transportType"] = instance.transport_type
    for key, value in (instance.metadata or {}).items():
        if key and key not in meta:
            meta[key] = value
    return meta


def _dedupe_and_sort(instances):
    instances = sorted(instances, key=lambda item: item.address())
    out = []
    seen = set()
    for instance in instances:
        if instance.address() in seen:
            continue
        seen.add(instance.address())
        out.append(instance)
    return out


def _same_instances(left, right):
    if left is None or right is None or len(left) != len(right):
        return False
    for a, b in zip(left, right):
        if (a.address() != b.address() or float(a.weight) != float(b.weight)
                or (a.transport_type or "") != (b.transport_type or "")):
            return False
    return True


class _Poller(object):
    def __init__(self, registry, service_key, listener):
        self._registry = registry
        self._service_key = service_key
        self._listener = listener
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="racerpc-consul-poll", daemon=True)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _run(self):
        last = None
        notified = False
        while not self._stop.is_set():
            try:
                instances = self._registry.fetch(self._service_key)
                self._registry.remember(self._service_key, instances)
                if not notified or not _same_instances(last, instances):
                    last = instances
                    notified = True
                    try:
                        self._listener(self._service_key, list(instances))
                    except Exception:  # 监听器异常不能中断轮询
                        pass
            except Exception:  # 注册中心抖动时保留缓存，下一轮重试
                pass
            self._stop.wait(self._registry.poll_interval)


class _Registration(object):
    def __init__(self, service_id, interval):
        self.service_id = service_id
        self._interval = interval
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="racerpc-consul-ttl", daemon=True)
        self._registry = None

    def start(self, registry):
        self._registry = registry
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _run(self):
        while not self._stop.wait(self._interval):
            if self._registry.closed:
                return
            try:
                self._registry.keepalive(self.service_id)
            except Exception:
                pass


class ConsulRegistry(Registry):
    def __init__(self, config):
        address = (config.address or "").strip()
        if not address:
            raise ValueError("consul address required")
        self._base_url = _normalize_base_url(address)
        parsed = urllib.parse.urlsplit(self._base_url)
        self._scheme = parsed.scheme
        self._host = parsed.hostname or ""
        self._port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self._base_path = parsed.path.rstrip("/")
        self._token = _extra(config, "token")
        self._username = config.username or ""
        self._password = config.password or ""
        self._namespace = (config.namespace or "").strip()
        self._ttl_seconds = max(1, _int_extra(config, "ttlSeconds", DEFAULT_TTL_SECONDS))
        poll_interval_ms = _int_extra(config, "pollIntervalMs", DEFAULT_POLL_INTERVAL_MS)
        self.poll_interval = max(MIN_POLL_INTERVAL_MS, poll_interval_ms) / 1000.0
        self._connect_timeout = _int_extra(
            config, "connectTimeoutMs", DEFAULT_CONNECT_TIMEOUT_MS) / 1000.0
        self._read_timeout = _int_extra(
            config, "readTimeoutMs", DEFAULT_READ_TIMEOUT_MS) / 1000.0
        self._cache = {}
        self._pollers = {}
        self._registered = {}
        self._mu = threading.RLock()
        self.closed = False

    # ---- Registry SPI -------------------------------------------------

    def register(self, instance, opts=None):
        if opts is None:
            opts = RegisterOptions()
        self._validate(instance)
        service_id = self.service_id(instance)
        body = {
            "ID": service_id,
            "Name": self.service_name(instance.service_key),
            "Address": instance.host,
            "Port": instance.port,
            "Tags": [
                "racerpc",
                "serviceKey=" + instance.service_key,
                "transportType=" + (instance.transport_type or ""),
            ],
            "Meta": _metadata(instance),
            "Weights": {"Passing": _weight_of(instance.weight)},
        }
        if opts.ephemeral:
            body["Check"] = {
                "TTL": "%ds" % self._ttl_seconds,
                "Status": "passing",
                "DeregisterCriticalServiceAfter": "%ds" % max(60, self._ttl_seconds * 3),
            }
        self._request("PUT", "/v1/agent/service/register", body)
        key = self._instance_key(instance)
        registration = None
        if opts.ephemeral:
            interval = max(0.3, self._ttl_seconds / 3.0)
            registration = _Registration(service_id, interval)
        with self._mu:
            previous = self._registered.get(key)
            self._registered[key] = registration
        if previous is not None:
            previous.stop()
        if registration is not None:
            registration.start(self)

    def unregister(self, instance):
        key = self._instance_key(instance)
        with self._mu:
            registration = self._registered.pop(key, None)
        service_id = self.service_id(instance)
        if registration is not None:
            service_id = registration.service_id
            registration.stop()
        self._request("PUT", "/v1/agent/service/deregister/" + urllib.parse.quote(service_id, safe=""))
        with self._mu:
            self._cache.pop(instance.service_key, None)

    def subscribe(self, service_key, opts, listener):
        if not (service_key or "").strip():
            raise ValueError("consul subscribe service_key required")
        if listener is None:
            raise ValueError("consul subscribe listener required")
        poller = _Poller(self, service_key, listener)
        with self._mu:
            if self.closed:
                raise RuntimeError("consul registry closed")
            previous = self._pollers.get(service_key)
            self._pollers[service_key] = poller
        if previous is not None:
            previous.stop()
        poller.start()

    def unsubscribe(self, service_key):
        with self._mu:
            poller = self._pollers.pop(service_key, None)
        if poller is not None:
            poller.stop()

    def list(self, service_key):
        try:
            instances = self.fetch(service_key)
            self.remember(service_key, instances)
            return list(instances)
        except Exception:
            with self._mu:
                return list(self._cache.get(service_key) or [])

    def close(self):
        with self._mu:
            if self.closed:
                return
            self.closed = True
            pollers = list(self._pollers.values())
            self._pollers = {}
            registrations = list(self._registered.values())
            self._registered = {}
        for poller in pollers:
            poller.stop()
        for registration in registrations:
            if registration is None:
                continue
            registration.stop()
            try:
                self._request(
                    "PUT",
                    "/v1/agent/service/deregister/"
                    + urllib.parse.quote(registration.service_id, safe=""))
            except Exception:
                continue

    # ---- 内部实现 ------------------------------------------------------

    def remember(self, service_key, instances):
        with self._mu:
            self._cache[service_key] = list(instances)

    def fetch(self, service_key):
        path = ("/v1/health/service/" + urllib.parse.quote(self.service_name(service_key), safe="")
                + "?passing=true")
        payload = self._request("GET", path)
        entries = json.loads(payload or "[]")
        instances = []
        for entry in entries if isinstance(entries, list) else []:
            if not isinstance(entry, dict):
                continue
            service = entry.get("Service") or {}
            node = entry.get("Node") or {}
            host = (service.get("Address") or node.get("Address") or "").strip()
            port = int(service.get("Port") or 0)
            if not host or port <= 0:
                continue
            meta = {str(k): str(v) for k, v in (service.get("Meta") or {}).items()}
            weight = 1.0
            raw_weight = meta.get("weight")
            if raw_weight:
                try:
                    weight = float(raw_weight)
                except ValueError:
                    weight = 1.0
            else:
                passing = ((service.get("Weights") or {}).get("Passing") or 0)
                if passing > 0:
                    weight = float(passing)
            instances.append(InstanceInfo(
                service_key=service_key,
                host=host,
                port=port,
                transport_type=meta.get("transportType", ""),
                weight=weight,
                metadata=meta))
        return _dedupe_and_sort(instances)

    def keepalive(self, service_id):
        self._request(
            "PUT",
            "/v1/agent/check/pass/service:" + urllib.parse.quote(service_id, safe=""))

    def service_name(self, service_key):
        hashed = self._namespace + "/" + service_key if self._namespace else service_key
        digest = hashlib.sha256(hashed.encode("utf-8")).hexdigest()
        return "racerpc-" + digest[:32]

    def service_id(self, instance):
        return "%s-%s-%d" % (
            self.service_name(instance.service_key), _sanitize(instance.host), instance.port)

    def _instance_key(self, instance):
        return instance.service_key + "@" + instance.address()

    @staticmethod
    def _validate(instance):
        if not (instance.service_key or "").strip():
            raise ValueError("consul instance service_key required")
        if not (instance.host or "").strip() or instance.port <= 0:
            raise ValueError("consul instance host and port required")

    def _request(self, method, path, body=None):
        payload = None
        headers = {"Accept": "application/json"}
        if body is not None:
            payload = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self._token:
            headers["X-Consul-Token"] = self._token
        if self._username:
            credentials = ("%s:%s" % (self._username, self._password)).encode("utf-8")
            headers["Authorization"] = "Basic " + base64.b64encode(credentials).decode("ascii")
        connection_class = (http.client.HTTPSConnection if self._scheme == "https"
                            else http.client.HTTPConnection)
        connection = connection_class(self._host, self._port, timeout=self._connect_timeout)
        try:
            connection.connect()
            if connection.sock is not None:
                connection.sock.settimeout(self._read_timeout)
            connection.request(method, self._base_path + path, body=payload, headers=headers)
            response = connection.getresponse()
            data = response.read()
            if response.status < 200 or response.status >= 300:
                raise RuntimeError("consul %s %s failed: %d %s" % (
                    method, path, response.status, data[:200].decode("utf-8", "replace")))
            return data.decode("utf-8")
        finally:
            connection.close()


class ConsulRegistryFactory(RegistryFactory):
    def create(self, config):
        return ConsulRegistry(config)

    def type(self):
        return "consul"
