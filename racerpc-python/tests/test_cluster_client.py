"""ClusterClient 测试：通过 StaticRegistry 发现实例 + 轮询 + 下线剔除。
对齐 Go client/cluster_test.go。
"""
import os
import sys
import threading
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod
from racerpc.client import RpcError
from racerpc.registry import StaticRegistry, InstanceInfo, default_register_options
from racerpc.cluster_client import ClusterClient

SERVICE_KEY = "default/demo.EchoService:1.0.0"


def _make_handler(tag):
    class _H(srv_mod.Handler):
        def handle(self, param_types, param_bytes):
            req = EchoReq()
            req.ParseFromString(param_bytes[0])
            return EchoResp(message=req.message, **{"from": tag})
    return _H()


class BlockingStaticRegistry(StaticRegistry):
    """模拟订阅调用阻塞，用于覆盖订阅进行中 close 的并发窗口。"""

    def __init__(self):
        super(BlockingStaticRegistry, self).__init__()
        self.entered = threading.Event()
        self.release = threading.Event()

    def subscribe(self, service_key, opts, listener):
        self.entered.set()
        self.release.wait(5)
        return super(BlockingStaticRegistry, self).subscribe(service_key, opts, listener)


class ClusterClientTest(unittest.TestCase):
    def test_stream_recv_queue_propagates_to_pooled_clients(self):
        reg = StaticRegistry()
        cc = ClusterClient(reg, stream_recv_queue=7)
        try:
            cc.subscribe(SERVICE_KEY)
            with mock.patch.object(cli_mod, "Client", return_value=mock.Mock()) as ctor:
                reg.register(InstanceInfo(
                    service_key=SERVICE_KEY, host="127.0.0.1", port=1))
            ctor.assert_called_once()
            self.assertEqual(7, ctor.call_args.kwargs["stream_recv_queue"])
        finally:
            cc.close()
            reg.close()

    def test_round_robin(self):
        s1 = srv_mod.Server(("127.0.0.1", 0))
        s1.register(SERVICE_KEY, "echo", _make_handler("s1"))
        s1.start()
        s2 = srv_mod.Server(("127.0.0.1", 0))
        s2.register(SERVICE_KEY, "echo", _make_handler("s2"))
        s2.start()
        try:
            _, p1 = s1.actual_addr()
            _, p2 = s2.actual_addr()
            reg = StaticRegistry()
            cc = ClusterClient(reg, load_balance="roundrobin")
            try:
                cc.subscribe(SERVICE_KEY)
                reg.register(InstanceInfo(service_key=SERVICE_KEY, host="127.0.0.1", port=p1))
                reg.register(InstanceInfo(service_key=SERVICE_KEY, host="127.0.0.1", port=p2))

                got = {}
                for _ in range(4):
                    resp = cc.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
                    got[getattr(resp, "from")] = got.get(getattr(resp, "from"), 0) + 1
                self.assertEqual(2, len(got), "expect round-robin to 2 instances, got %s" % got)
            finally:
                cc.close()
                reg.close()
        finally:
            s1.stop()
            s2.stop()

    def test_reconnect_without_registry_change(self):
        server = srv_mod.Server(("127.0.0.1", 0))
        server.register(SERVICE_KEY, "echo", _make_handler("s1"))
        server.start()
        self.addCleanup(server.stop)
        reg = StaticRegistry()
        self.addCleanup(reg.close)
        client = ClusterClient(reg)
        self.addCleanup(client.close)
        client.subscribe(SERVICE_KEY)
        host, port = server.actual_addr()
        reg.register(InstanceInfo(service_key=SERVICE_KEY, host=host, port=port))

        def call():
            return client.call(SERVICE_KEY, "echo", [EchoReq(message="again")], EchoResp())

        self.assertEqual("again", call().message)
        server.disconnect_all()
        deadline = time.monotonic() + 5
        while True:
            try:
                self.assertEqual("again", call().message)
                break
            except (RpcError, OSError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.025)

    def test_removes_down_instance(self):
        s1 = srv_mod.Server(("127.0.0.1", 0))
        s1.register(SERVICE_KEY, "echo", _make_handler("s1"))
        s1.start()
        try:
            _, p1 = s1.actual_addr()
            reg = StaticRegistry()
            cc = ClusterClient(reg)
            try:
                cc.subscribe(SERVICE_KEY)
                inst = InstanceInfo(service_key=SERVICE_KEY, host="127.0.0.1", port=p1)
                reg.register(inst)

                resp = cc.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
                self.assertEqual("s1", getattr(resp, "from"))

                reg.unregister(inst)
                with self.assertRaises(Exception):
                    cc.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
            finally:
                cc.close()
                reg.close()
        finally:
            s1.stop()

    def test_failover_retries_idempotent_network_error(self):
        s1, s2, reg, cc = self._start_failover_cluster()
        try:
            s1.stop()
            s1.disconnect_all()
            resp = cc.call(SERVICE_KEY, "echo", [EchoReq(message="retry")], EchoResp())
            self.assertEqual("s2", getattr(resp, "from"))
        finally:
            cc.close()
            reg.close()
            s1.stop()
            s2.stop()

    def test_failover_does_not_retry_non_idempotent_call(self):
        s1, s2, reg, cc = self._start_failover_cluster()
        try:
            s1.stop()
            s1.disconnect_all()
            with self.assertRaises(Exception):
                cc.call(SERVICE_KEY, "echo", [EchoReq(message="once")], EchoResp(),
                        idempotent=False)
        finally:
            cc.close()
            reg.close()
            s1.stop()
            s2.stop()

    @staticmethod
    def _start_failover_cluster():
        s1 = srv_mod.Server(("127.0.0.1", 0))
        s1.register(SERVICE_KEY, "echo", _make_handler("s1"))
        s1.start()
        s2 = srv_mod.Server(("127.0.0.1", 0))
        s2.register(SERVICE_KEY, "echo", _make_handler("s2"))
        s2.start()
        reg = StaticRegistry()
        cc = ClusterClient(reg, load_balance="roundrobin", retries=2, idempotent=True)
        cc.subscribe(SERVICE_KEY)
        for srv in (s1, s2):
            host, port = srv.actual_addr()
            reg.register(InstanceInfo(service_key=SERVICE_KEY, host=host, port=port))
        return s1, s2, reg, cc


class ClusterClientLifecycleTest(unittest.TestCase):
    """关闭语义：必须退订，且在途推送不能把连接重新建回来。"""

    def test_close_unsubscribes_and_ignores_late_updates(self):
        reg = StaticRegistry()
        cc = ClusterClient(reg)
        cc.subscribe(SERVICE_KEY)
        cc.close()
        self.assertEqual([], cc._subscriptions)
        with mock.patch.object(cli_mod, "Client",
                               side_effect=AssertionError("must not dial after close")):
            reg.register(InstanceInfo(service_key=SERVICE_KEY, host="127.0.0.1", port=1))
        self.assertEqual({}, cc._pools)
        with self.assertRaises(RuntimeError):
            cc.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())

    def test_close_is_idempotent(self):
        reg = StaticRegistry()
        cc = ClusterClient(reg)
        cc.subscribe(SERVICE_KEY)
        cc.close()
        cc.close()
        self.assertEqual([], cc._subscriptions)

    def test_close_keeps_sibling_subscription(self):
        reg = StaticRegistry()
        first = ClusterClient(reg)
        second = ClusterClient(reg)
        try:
            first.subscribe(SERVICE_KEY)
            second.subscribe(SERVICE_KEY)
            first.close()
            with mock.patch.object(cli_mod, "Client",
                                   side_effect=RuntimeError("no dial")):
                reg.register(InstanceInfo(
                    service_key=SERVICE_KEY, host="127.0.0.1", port=1))
            self.assertEqual({}, first._instances)
            self.assertEqual(1, len(second._instances.get(SERVICE_KEY, [])))
        finally:
            second.close()
            reg.close()

    def test_subscribe_after_close_rejected(self):
        reg = StaticRegistry()
        cc = ClusterClient(reg)
        cc.close()
        with self.assertRaises(RuntimeError):
            cc.subscribe(SERVICE_KEY)

    def test_close_during_subscribe_releases_late_listener(self):
        reg = BlockingStaticRegistry()
        cc = ClusterClient(reg)
        errors = []

        def run():
            try:
                cc.subscribe(SERVICE_KEY)
            except Exception as exc:  # noqa: BLE001 - 测试需要捕获并发关闭错误
                errors.append(exc)

        worker = threading.Thread(target=run)
        worker.start()
        self.assertTrue(reg.entered.wait(5))
        cc.close()
        reg.release.set()
        worker.join(5)

        self.assertFalse(worker.is_alive())
        self.assertEqual(1, len(errors))
        self.assertIn("cluster client closed", str(errors[0]))
        group = reg._groups.get(SERVICE_KEY)
        self.assertTrue(group is None or group.size() == 0)
        reg.close()


if __name__ == "__main__":
    unittest.main()
