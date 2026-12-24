"""StaticRegistry 测试，对齐 Go registry/static_test.go。"""
import types
import unittest

from racerpc.registry import (
    StaticRegistry, InstanceInfo, default_register_options, SubscribeOptions, AP, CP,
    RegisterOptions, RegistryConfig,
)
from racerpc.registry.nacos import NacosRegistry, NacosRegistryFactory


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

    def test_convert_accepts_sdk_dict_payload(self):
        response = {"hosts": [
            {"ip": "10.0.0.1", "port": "8081", "weight": "2.5",
             "metadata": {"transportType": "native"}},
        ]}
        infos = NacosRegistry._convert(response, "svc")
        self.assertEqual(1, len(infos))
        self.assertEqual("10.0.0.1", infos[0].host)
        self.assertEqual(8081, infos[0].port)
        self.assertEqual(2.5, infos[0].weight)
        self.assertEqual("native", infos[0].transport_type)

    def test_convert_empty_payload(self):
        self.assertEqual([], NacosRegistry._convert({"hosts": []}, "svc"))
        self.assertEqual([], NacosRegistry._convert(None, "svc"))

    def test_instance_info_default_weight_is_one(self):
        self.assertEqual(1.0, InstanceInfo(service_key="svc", host="h", port=1).weight)


class FakeNaming(object):
    def __init__(self):
        self.calls = []
        self.instances = []
        self.closed = False
        self.listener = None
        self.stopped = False

    def add_naming_instance(self, *args, **kwargs):
        self.calls.append(("add", args, kwargs))

    def remove_naming_instance(self, *args, **kwargs):
        self.calls.append(("remove", args, kwargs))

    def list_naming_instance(self, *args, **kwargs):
        self.calls.append(("list", args, kwargs))
        return {"hosts": self.instances}

    def subscribe(self, listener_fn, listener_interval=7, *args, **kwargs):
        self.calls.append(("subscribe", (listener_fn, listener_interval) + args, kwargs))
        self.listener = listener_fn

    def unsubscribe(self, service_name, listener_name=None):
        self.calls.append(("unsubscribe", (service_name, listener_name), {}))

    def stop_subscribe(self):
        self.stopped = True

    def close(self):
        self.closed = True


class NacosRegistryTest(unittest.TestCase):
    def test_register_and_unregister_use_group_cluster_and_ephemeral(self):
        naming = FakeNaming()
        registry = NacosRegistry(naming, group_name="racerpc-it", cluster_name="gray")
        instance = InstanceInfo(service_key="svc", host="10.0.0.8", port=18888,
                                transport_type="native", weight=1.5,
                                metadata={"zone": "az1"})
        registry.register(instance, RegisterOptions(consistency_level=CP, ephemeral=False))
        _, _, add_kwargs = naming.calls[0]
        self.assertEqual("racerpc-it", add_kwargs["group_name"])
        self.assertEqual("gray", add_kwargs["cluster_name"])
        self.assertFalse(add_kwargs["ephemeral"])
        self.assertEqual("native", add_kwargs["metadata"]["transportType"])

        registry.unregister(instance)
        _, _, remove_kwargs = naming.calls[1]
        self.assertEqual("racerpc-it", remove_kwargs["group_name"])
        self.assertEqual("gray", remove_kwargs["cluster_name"])
        self.assertFalse(remove_kwargs["ephemeral"])

    def test_subscribe_and_unsubscribe_pass_group_cluster(self):
        naming = FakeNaming()
        naming.instances = [types.SimpleNamespace(
            ip="10.0.0.9", port=18889, weight=2.0,
            metadata={"transportType": "grpc"})]
        registry = NacosRegistry(naming, group_name="g", cluster_name="c")
        updates = []
        registry.subscribe("svc", None, lambda svc, insts: updates.append(insts))
        event_listener, interval, service_name = naming.calls[0][1]
        subscribe_kwargs = naming.calls[0][2]
        self.assertEqual("svc", service_name)
        self.assertEqual(7, interval)
        self.assertTrue(event_listener.listener_name.startswith("racerpc-"))
        self.assertEqual("g", subscribe_kwargs["group_name"])
        self.assertEqual("c", subscribe_kwargs["clusters"])
        self.assertTrue(subscribe_kwargs["healthy_only"])

        naming.listener.launch("ADDED", naming.instances[0])
        self.assertEqual(1, len(updates))
        self.assertEqual("grpc", updates[0][0].transport_type)
        self.assertEqual("10.0.0.9:18889", updates[0][0].address())

        registry.unsubscribe("svc")
        unsubscribe_call = [call for call in naming.calls if call[0] == "unsubscribe"][0]
        self.assertEqual(
            ("svc", event_listener.listener_name), unsubscribe_call[1])

    def test_list_reads_hosts_from_sdk_response(self):
        naming = FakeNaming()
        naming.instances = [types.SimpleNamespace(
            ip="10.0.0.10", port=19999, weight=0.5, metadata={})]
        registry = NacosRegistry(naming, group_name="g", cluster_name="c")
        infos = registry.list("svc")
        self.assertEqual(1, len(infos))
        self.assertEqual(0.5, infos[0].weight)
        list_kwargs = naming.calls[0][2]
        self.assertEqual("g", list_kwargs["group_name"])
        self.assertEqual("c", list_kwargs["clusters"])
        self.assertTrue(list_kwargs["healthy_only"])

    def test_factory_reads_group_and_cluster_from_config(self):
        naming = FakeNaming()
        config = RegistryConfig(type="nacos", address="127.0.0.1:8848",
                                extra={"group": "racerpc-it", "cluster": "gray"})
        registry = NacosRegistryFactory(lambda _: naming).create(config)
        registry.register(InstanceInfo(service_key="svc", host="h", port=1))
        self.assertEqual("racerpc-it", naming.calls[0][2]["group_name"])
        self.assertEqual("gray", naming.calls[0][2]["cluster_name"])
        registry.close()
        self.assertTrue(naming.closed)
        self.assertTrue(naming.stopped)

    def test_close_unsubscribes_tracked_listeners(self):
        naming = FakeNaming()
        registry = NacosRegistry(naming)
        registry.subscribe("svc", None, lambda svc, insts: None)
        event_listener = naming.listener
        registry.close()
        unsubscribe_call = [call for call in naming.calls if call[0] == "unsubscribe"][0]
        self.assertEqual(("svc", event_listener.listener_name), unsubscribe_call[1])


if __name__ == "__main__":
    unittest.main()
