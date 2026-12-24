"""ConsulRegistry 测试，用标准库 HTTP 服务模拟 Consul Agent。"""
import json
import threading
import time
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from racerpc.registry import (
    ConsulRegistry, ConsulRegistryFactory, InstanceInfo, RegistryConfig,
    default_register_options, SubscribeOptions,
)

SERVICE_KEY = "default/com.example.OrderService:1.0.0"


class _State(object):
    def __init__(self):
        self.services = {}
        self.passes = 0
        self.token = None
        self.auth = None
        self.lock = threading.Lock()


class _Handler(BaseHTTPRequestHandler):
    def do_PUT(self):
        state = self.server.state
        parsed = urllib.parse.urlsplit(self.path)
        with state.lock:
            state.token = self.headers.get("X-Consul-Token")
            state.auth = self.headers.get("Authorization")
        if parsed.path == "/v1/agent/service/register":
            length = int(self.headers.get("Content-Length") or 0)
            entry = json.loads(self.rfile.read(length).decode("utf-8"))
            with state.lock:
                state.services[entry["ID"]] = entry
            self._respond(200, b"")
            return
        if parsed.path.startswith("/v1/agent/service/deregister/"):
            service_id = urllib.parse.unquote(
                parsed.path[len("/v1/agent/service/deregister/"):])
            with state.lock:
                state.services.pop(service_id, None)
            self._respond(200, b"")
            return
        if parsed.path.startswith("/v1/agent/check/pass/"):
            with state.lock:
                state.passes += 1
            self._respond(200, b"")
            return
        self._respond(404, b"{}")

    def do_GET(self):
        state = self.server.state
        parsed = urllib.parse.urlsplit(self.path)
        with state.lock:
            state.token = self.headers.get("X-Consul-Token")
            state.auth = self.headers.get("Authorization")
        if not parsed.path.startswith("/v1/health/service/"):
            self._respond(404, b"{}")
            return
        name = urllib.parse.unquote(parsed.path[len("/v1/health/service/"):])
        entries = []
        with state.lock:
            for service in state.services.values():
                if service.get("Name") != name:
                    continue
                entries.append({
                    "Node": {"Address": service.get("Address")},
                    "Service": {
                        "Address": service.get("Address"),
                        "Port": service.get("Port"),
                        "Meta": service.get("Meta") or {},
                        "Weights": service.get("Weights") or {},
                    },
                })
        self._respond(200, json.dumps(entries).encode("utf-8"))

    def _respond(self, status, payload):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if payload:
            self.wfile.write(payload)

    def log_message(self, *args):
        pass


class _FakeConsul(object):
    def __init__(self):
        self.state = _State()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.state = self.state
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def address(self):
        return "127.0.0.1:%d" % self.server.server_address[1]

    def stop(self):
        self.server.shutdown()
        self.server.server_close()

    def registered_count(self):
        with self.state.lock:
            return len(self.state.services)


def _config(fake):
    return RegistryConfig(
        type="consul",
        address=fake.address(),
        username="user",
        password="pass",
        extra={
            "ttlSeconds": "1",
            "pollIntervalMs": "200",
            "token": "secret-token",
        })


def _instance(port, weight=1.0):
    return InstanceInfo(
        service_key=SERVICE_KEY,
        host="127.0.0.1",
        port=port,
        transport_type="native",
        weight=weight,
        metadata={"zone": "zone-%d" % port})


def _wait(condition, timeout=6.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


class ConsulRegistryTest(unittest.TestCase):
    def setUp(self):
        self.fake = _FakeConsul().start()
        self.registry = ConsulRegistry(_config(self.fake))

    def tearDown(self):
        self.registry.close()
        self.fake.stop()

    def test_register_list_subscribe_unregister(self):
        self.registry.register(_instance(19001), default_register_options())
        self.registry.register(_instance(19002, 3.0), default_register_options())

        listed = self.registry.list(SERVICE_KEY)
        self.assertEqual(2, len(listed))
        self.assertEqual("127.0.0.1:19001", listed[0].address())
        self.assertEqual("127.0.0.1:19002", listed[1].address())
        self.assertAlmostEqual(3.0, listed[1].weight)
        self.assertEqual("native", listed[1].transport_type)
        self.assertEqual("zone-19002", listed[1].metadata["zone"])
        self.assertEqual("secret-token", self.fake.state.token)
        self.assertTrue(self.fake.state.auth)

        events = []
        self.registry.subscribe(
            SERVICE_KEY, SubscribeOptions(),
            lambda key, instances: events.append((key, list(instances))))
        self.assertTrue(_wait(lambda: any(len(e[1]) == 2 for e in events)))

        self.registry.register(_instance(19003), default_register_options())
        self.assertTrue(_wait(lambda: any(len(e[1]) == 3 for e in events)))
        self.registry.unregister(_instance(19003))
        self.assertTrue(_wait(lambda: any(len(e[1]) == 2 for e in events[-1:])))

        self.assertTrue(_wait(lambda: self.fake.state.passes > 0, timeout=3.0))
        self.registry.unsubscribe(SERVICE_KEY)
        self.registry.close()
        self.assertEqual(0, self.fake.registered_count())

    def test_list_falls_back_to_cache(self):
        self.registry.register(_instance(19011), default_register_options())
        self.assertEqual(1, len(self.registry.list(SERVICE_KEY)))

        self.fake.stop()

        cached = self.registry.list(SERVICE_KEY)
        self.assertEqual(1, len(cached))
        self.assertEqual("127.0.0.1:19011", cached[0].address())
        self.fake = _FakeConsul().start()  # 供 tearDown 关闭

    def test_multiple_listeners_share_poller_and_unsubscribe_individually(self):
        self.registry.register(_instance(19021), default_register_options())
        first_events, second_events = [], []
        first = lambda key, instances: first_events.append(list(instances))
        second = lambda key, instances: second_events.append(list(instances))
        self.registry.subscribe(SERVICE_KEY, SubscribeOptions(), first)
        self.assertTrue(_wait(lambda: any(len(e) == 1 for e in first_events)))

        self.registry.subscribe(SERVICE_KEY, SubscribeOptions(), second)
        self.assertEqual(1, len(self.registry._pollers))
        # 后加入的监听器立即拿到当前快照。
        self.assertEqual(1, len(second_events))
        self.assertEqual("127.0.0.1:19021", second_events[0][0].address())

        self.registry.unsubscribe_listener(SERVICE_KEY, first)
        self.assertEqual(1, len(self.registry._pollers))
        self.registry.register(_instance(19022, 2.0), default_register_options())
        self.assertTrue(_wait(lambda: any(len(e) == 2 for e in second_events)))
        self.assertEqual(1, len(first_events))

        self.registry.unsubscribe_listener(SERVICE_KEY, second)
        self.assertEqual({}, self.registry._pollers)

    def test_factory_type(self):
        factory = ConsulRegistryFactory()
        self.assertEqual("consul", factory.type())
        created = factory.create(_config(self.fake))
        try:
            self.assertIsInstance(created, ConsulRegistry)
        finally:
            created.close()

    def test_service_name_is_hashed(self):
        name = self.registry.service_name(SERVICE_KEY)
        self.assertTrue(name.startswith("racerpc-"))
        self.assertEqual(40, len(name))
        self.assertEqual(name, self.registry.service_name(SERVICE_KEY))


if __name__ == "__main__":
    unittest.main()
