"""ZooKeeperRegistry 测试。

路径 / 节点数据格式部分不依赖真实 ZooKeeper；集成用例读取 RACERPC_ZK_ADDR，
未设置时自动跳过，与 Go racerpc-go/registry/zookeeper_test.go 对齐。
"""
import base64
import json
import os
import threading
import time
import unittest

from racerpc.registry import InstanceInfo, RegistryConfig, SubscribeOptions
from racerpc.registry.zookeeper import (
    ZooKeeperRegistry, ZooKeeperRegistryFactory, base_path, decode_instance,
    instance_payload, node_prefix, _servers,
)

SERVICE_KEY = "pay/PayService:1.0.0"


def _config(address="127.0.0.1:2181", **kwargs):
    namespace = kwargs.pop("namespace", "")
    extra = kwargs.pop("extra", {})
    return RegistryConfig(
        type="zookeeper", address=address, namespace=namespace, extra=extra)


def _instance(port, weight=1.0, host="10.1.2.3"):
    return InstanceInfo(
        service_key=SERVICE_KEY,
        host=host,
        port=port,
        transport_type="native",
        weight=weight,
        metadata={"zone": "a"})


def _wait(condition, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


class _FakeClient(object):
    """只覆盖注册状态机用到的方法，避免会话恢复用例依赖真实 ZooKeeper。"""

    def __init__(self):
        self.connected = True
        self.fail_create = False
        self.created = []
        self.deleted = []
        self.children = {}

    def ensure_path(self, path):
        self.children.setdefault(path, [])

    def create(self, path, value=None, makepath=False, ephemeral=False, sequence=False):
        if self.fail_create:
            raise RuntimeError("session lost")
        self.created.append(path)
        return path + "0000000001"

    def delete(self, path):
        self.deleted.append(path)

    def get_children(self, path, watch=None):
        return list(self.children.get(path, []))


def _bare_registry(client):
    registry = object.__new__(ZooKeeperRegistry)
    registry.address = "127.0.0.1:2181"
    registry.base_path = "/racerpc"
    registry._client = client
    registry._cache = {}
    registry._watchers = {}
    registry._registered = {}
    registry._registered_paths = {}
    registry._needs_reregister = set()
    registry._session_lost = False
    registry._mu = threading.RLock()
    registry._sub_mu = threading.Lock()
    registry._registration_mu = threading.Lock()
    registry._maintenance_mu = threading.Lock()
    registry.closed = False
    return registry


class ZooKeeperLayoutTest(unittest.TestCase):
    def test_base_path(self):
        self.assertEqual("/racerpc", base_path(_config()))
        self.assertEqual(
            "/racerpc/prod-cluster", base_path(_config(namespace="/prod/cluster")))
        self.assertEqual(
            "/custom/root",
            base_path(_config(namespace="prod", extra={"basePath": "custom/root/"})))

    def test_service_path_encodes_service_key(self):
        registry = object.__new__(ZooKeeperRegistry)
        registry.base_path = "/racerpc"
        want = "/racerpc/" + base64.urlsafe_b64encode(
            SERVICE_KEY.encode("utf-8")).decode("ascii").rstrip("=")
        self.assertEqual(want, registry.service_path(SERVICE_KEY))
        self.assertNotIn("=", want)

    def test_node_prefix_sanitizes_address(self):
        self.assertEqual("10.0.0.1_8080", node_prefix(_instance(8080, host="10.0.0.1")))
        self.assertEqual("host_x_8080", node_prefix(_instance(8080, host="host/x")))

    def test_servers_split_connect_string(self):
        self.assertEqual(
            ["10.0.0.1:2181", "10.0.0.2:2181"],
            _servers(" 10.0.0.1:2181,10.0.0.2:2181 , "))

    def test_multiple_listeners_share_one_watcher(self):
        registry = _bare_registry(_FakeClient())
        first_events, second_events = [], []
        first = lambda key, insts: first_events.append(list(insts))
        second = lambda key, insts: second_events.append(list(insts))
        registry.subscribe(SERVICE_KEY, SubscribeOptions(), first)
        registry.subscribe(SERVICE_KEY, SubscribeOptions(), second)
        self.assertEqual(1, len(registry._watchers))
        self.assertTrue(_wait(lambda: first_events and second_events))

        registry.unsubscribe_listener(SERVICE_KEY, first)
        self.assertEqual(1, len(registry._watchers))
        registry.unsubscribe_listener(SERVICE_KEY, second)
        self.assertEqual({}, registry._watchers)

    def test_instance_payload_matches_java_layout(self):
        payload = instance_payload(_instance(8080, weight=0))
        self.assertEqual(
            {"host": "10.1.2.3", "port": 8080, "weight": 1.0,
             "transportType": "native", "metadata": {"zone": "a"}},
            payload)

    def test_decode_instance(self):
        instance = decode_instance(SERVICE_KEY, json.dumps(
            {"host": "10.20.30.40", "port": 18080, "weight": 2.0,
             "transportType": "native", "metadata": {"zone": "java"}}).encode("utf-8"))
        self.assertEqual("10.20.30.40:18080", instance.address())
        self.assertEqual("native", instance.transport_type)
        self.assertEqual("java", instance.metadata["zone"])
        self.assertAlmostEqual(2.0, instance.weight)

    def test_decode_instance_rejects_invalid_payload(self):
        for payload in (b"", b"not-json", b"[]", b"{}",
                        b'{"host":"","port":8080}', b'{"host":"10.0.0.1","port":0}',
                        b'{"host":"10.0.0.1","port":"-1"}'):
            self.assertIsNone(decode_instance(SERVICE_KEY, payload), payload)

    def test_registry_rejects_missing_address(self):
        with self.assertRaises(ValueError):
            ZooKeeperRegistry(_config(address="  "))

    def test_registry_rejects_invalid_timeout(self):
        with self.assertRaises(ValueError):
            ZooKeeperRegistry(_config(extra={"sessionTimeoutMs": "abc"}))

    def test_factory_type(self):
        self.assertEqual("zookeeper", ZooKeeperRegistryFactory().type())

    def test_register_replaces_previous_node(self):
        client = _FakeClient()
        registry = _bare_registry(client)
        registry.register(_instance(20881))
        registry.register(_instance(20881))

        key = SERVICE_KEY + "@10.1.2.3:20881"
        self.assertEqual(1, len(registry._registered_paths))
        self.assertEqual(1, len(client.deleted))
        self.assertTrue(registry._registered_paths[key].endswith("0000000001"))

    def test_session_lost_reregisters_all_instances(self):
        client = _FakeClient()
        registry = _bare_registry(client)
        instance = _instance(20881)
        key = SERVICE_KEY + "@10.1.2.3:20881"
        registry._registered[key] = instance
        registry._registered_paths[key] = "/racerpc/x/10.1.2.3_20881-0000000000"

        registry._on_session_lost()
        self.assertTrue(registry._session_lost)
        self.assertEqual({}, registry._registered_paths)
        self.assertEqual({key}, registry._needs_reregister)

        registry._reregister_all()
        self.assertEqual(set(), registry._needs_reregister)
        self.assertEqual(1, len(client.created))
        self.assertTrue(registry._registered_paths[key].endswith("0000000001"))

    def test_unregister_during_session_loss_drops_pending_key(self):
        client = _FakeClient()
        registry = _bare_registry(client)
        instance = _instance(20881)
        key = SERVICE_KEY + "@10.1.2.3:20881"
        registry._registered[key] = instance
        registry._on_session_lost()

        registry.unregister(instance)
        self.assertEqual(set(), registry._needs_reregister)
        registry._reregister_all()
        self.assertEqual([], client.created)

    def test_restore_retries_after_failed_create(self):
        client = _FakeClient()
        registry = _bare_registry(client)
        instance = _instance(20881)
        key = SERVICE_KEY + "@10.1.2.3:20881"
        registry._registered[key] = instance
        registry._on_session_lost()

        client.fail_create = True
        registry._reregister_all()
        self.assertEqual({key}, registry._needs_reregister)
        self.assertTrue(registry._session_lost)

        client.fail_create = False
        registry._reregister_all()
        self.assertEqual(set(), registry._needs_reregister)
        self.assertTrue(registry._registered_paths[key].endswith("0000000001"))


class ZooKeeperIntegrationTest(unittest.TestCase):
    def setUp(self):
        address = (os.environ.get("RACERPC_ZK_ADDR") or "").strip()
        if not address:
            self.skipTest("RACERPC_ZK_ADDR not set")
        self.base_path = "/racerpc-it-%s" % format(time.time_ns(), "x")
        self.registry = ZooKeeperRegistry(_config(
            address=address,
            extra={"basePath": self.base_path, "connectionTimeoutMs": "20000"}))

    def tearDown(self):
        self._cleanup()
        self.registry.close()

    def _cleanup(self):
        client = self.registry._client
        try:
            services = client.get_children(self.base_path)
        except Exception:
            return
        for service in services:
            path = self.base_path + "/" + service
            try:
                children = client.get_children(path)
            except Exception:
                continue
            for child in children:
                try:
                    client.delete(path + "/" + child)
                except Exception:
                    pass
            try:
                client.delete(path)
            except Exception:
                pass
        try:
            client.delete(self.base_path)
        except Exception:
            pass

    def test_register_list_unregister(self):
        self.registry.register(_instance(20881))
        listed = self.registry.list(SERVICE_KEY)
        self.assertEqual(1, len(listed))
        self.assertEqual("10.1.2.3:20881", listed[0].address())
        self.assertEqual("native", listed[0].transport_type)
        self.assertEqual("a", listed[0].metadata["zone"])

        # 同一实例重复注册只保留一个节点。
        self.registry.register(_instance(20881))
        self.assertEqual(1, len(self.registry.list(SERVICE_KEY)))

        self.registry.register(_instance(20882))
        listed = self.registry.list(SERVICE_KEY)
        self.assertEqual(["10.1.2.3:20881", "10.1.2.3:20882"],
                         [item.address() for item in listed])

        self.registry.unregister(_instance(20881))
        listed = self.registry.list(SERVICE_KEY)
        self.assertEqual(["10.1.2.3:20882"], [item.address() for item in listed])

        self.registry.unregister(_instance(20882))
        self.assertEqual([], self.registry.list(SERVICE_KEY))

    def test_subscribe_notifies_on_change(self):
        events = []
        self.registry.subscribe(
            SERVICE_KEY, SubscribeOptions(),
            lambda key, instances: events.append((key, list(instances))))
        self.assertTrue(_wait(lambda: any(len(item[1]) == 0 for item in events)))

        self.registry.register(_instance(20880))
        self.assertTrue(_wait(lambda: any(len(item[1]) == 1 for item in events)))
        self.assertEqual("10.1.2.3:20880", events[-1][1][0].address())

        self.registry.unregister(_instance(20880))
        self.assertTrue(_wait(lambda: any(len(item[1]) == 0 for item in events[1:])))

    def test_reads_java_layout(self):
        payload = json.dumps({
            "host": "10.20.30.40", "port": 18080, "weight": 1.0,
            "transportType": "native", "metadata": {"zone": "java"},
        }).encode("utf-8")
        service_path = self.registry.service_path(SERVICE_KEY)
        self.registry._ensure_path(service_path)
        self.registry._client.create(
            service_path + "/10.20.30.40_18080-", payload,
            ephemeral=True, sequence=True)

        listed = self.registry.list(SERVICE_KEY)
        self.assertEqual(1, len(listed))
        self.assertEqual("10.20.30.40:18080", listed[0].address())
        self.assertEqual("java", listed[0].metadata["zone"])


if __name__ == "__main__":
    unittest.main()

