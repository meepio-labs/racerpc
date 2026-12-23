"""Provider 注册生命周期测试，对齐 Go server/registry_test.go。"""
import os
import socket
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from racerpc import registry
from racerpc import server as srv_mod

SERVICE_KEY = "default/demo.Echo:1.0.0"


class _FailingRegistry(registry.StaticRegistry):
    def register(self, instance, opts=None):
        raise RuntimeError("registry down")


class ServerRegistryTest(unittest.TestCase):
    def test_publish_registers_actual_port_and_unregisters_on_shutdown(self):
        reg = registry.StaticRegistry()
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.publish(reg, registry.InstanceInfo(service_key=SERVICE_KEY))
        srv.start()
        try:
            _, want_port = srv.actual_addr()
            instances = reg.list(SERVICE_KEY)
            self.assertEqual(1, len(instances))
            got = instances[0]
            self.assertEqual("127.0.0.1", got.host)
            self.assertEqual("127.0.0.1:%d" % want_port, got.address())
            self.assertEqual("native", got.transport_type)

            self.assertTrue(srv.shutdown(timeout=2.0))
            self.assertEqual([], reg.list(SERVICE_KEY))
        finally:
            srv.stop()

    def test_start_fails_and_closes_listener_when_register_fails(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.publish(_FailingRegistry(),
                    registry.InstanceInfo(service_key=SERVICE_KEY))

        with self.assertRaises(RuntimeError):
            srv.start()

        host, port = srv.actual_addr()
        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            with self.assertRaises(OSError):
                conn.settimeout(0.3)
                conn.connect((host, port))
        finally:
            conn.close()

    def test_publish_replaces_wildcard_listen_host(self):
        reg = registry.StaticRegistry()
        srv = srv_mod.Server(("0.0.0.0", 0))
        srv.publish(reg, registry.InstanceInfo(service_key=SERVICE_KEY))
        srv.start()
        try:
            instances = reg.list(SERVICE_KEY)
            self.assertEqual(1, len(instances))
            self.assertNotIn(instances[0].host, ("", "0.0.0.0", "::", "[::]"))
        finally:
            srv.stop()

    def test_stop_unregisters_published_instance(self):
        reg = registry.StaticRegistry()
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.publish(reg, registry.InstanceInfo(service_key=SERVICE_KEY))
        srv.start()
        srv.stop()
        self.assertEqual([], reg.list(SERVICE_KEY))
        srv.stop()  # 幂等


if __name__ == "__main__":
    unittest.main()
