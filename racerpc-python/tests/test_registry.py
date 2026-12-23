"""StaticRegistry 测试，对齐 Go registry/static_test.go。"""
import types
import unittest

from racerpc.registry import (
    StaticRegistry, InstanceInfo, default_register_options, SubscribeOptions, AP,
)
from racerpc.registry.nacos import NacosRegistry


class StaticRegistryTest(unittest.TestCase):
    def test_register_and_list(self):
        r = StaticRegistry()
        try:
            inst = InstanceInfo(service_key="svc", host="127.0.0.1", port=8080, weight=1)
            r.register(inst)
            lst = r.list("svc")
            self.assertEqual(1, len(lst))
            self.assertEqual("127.0.0.1:8080", lst[0].address())
        finally:
            r.close()

    def test_dedup_on_register(self):
        r = StaticRegistry()
        try:
            inst = InstanceInfo(service_key="svc", host="127.0.0.1", port=8080)
            r.register(inst)
            r.register(inst)
            self.assertEqual(1, len(r.list("svc")))
        finally:
            r.close()

    def test_unregister(self):
        r = StaticRegistry()
        try:
            inst = InstanceInfo(service_key="svc", host="127.0.0.1", port=8080)
            r.register(inst)
            r.unregister(inst)
            self.assertEqual(0, len(r.list("svc")))
        finally:
            r.close()

    def test_list_fallback_empty(self):
        r = StaticRegistry()
        try:
            lst = r.list("not-exist")
            self.assertEqual(0, len(lst))
        finally:
            r.close()

    def test_subscribe_notify(self):
        r = StaticRegistry()
        try:
            notified = []
            r.subscribe("svc", SubscribeOptions(consistency_level=AP),
                        lambda svc, insts: notified.append(list(insts)))
            r.register(InstanceInfo(service_key="svc", host="h1", port=1))
            r.register(InstanceInfo(service_key="svc", host="h2", port=2))
            self.assertEqual(2, len(notified))
            self.assertEqual(1, len(notified[0]))
            self.assertEqual("h1", notified[0][0].host)
            self.assertEqual(2, len(notified[1]))
        finally:
            r.close()

    def test_subscribe_existing_notify(self):
        r = StaticRegistry()
        try:
            r.register(InstanceInfo(service_key="svc", host="h1", port=1))
            received = []
            r.subscribe("svc", SubscribeOptions(consistency_level=AP),
                        lambda svc, insts: received.append(list(insts)))
            self.assertEqual(1, len(received))
            self.assertEqual("h1", received[0][0].host)
        finally:
            r.close()


class NacosConvertTest(unittest.TestCase):
    """Nacos 小数权重不能被截断，与 Java / Go 的 double 权重对齐。"""

    def test_convert_keeps_fractional_weight(self):
        insts = [types.SimpleNamespace(ip="127.0.0.1", port=8080, weight=0.5,
                                       metadata={"transportType": "native"})]
        infos = NacosRegistry._convert(insts, "svc")
        self.assertEqual(1, len(infos))
        self.assertEqual(0.5, infos[0].weight)
        self.assertEqual("native", infos[0].transport_type)

    def test_convert_defaults_weight_to_one(self):
        insts = [types.SimpleNamespace(ip="127.0.0.1", port=8080, metadata={})]
        infos = NacosRegistry._convert(insts, "svc")
        self.assertEqual(1.0, infos[0].weight)

    def test_instance_info_default_weight_is_one(self):
        self.assertEqual(1.0, InstanceInfo(service_key="svc", host="h", port=1).weight)


if __name__ == "__main__":
    unittest.main()
