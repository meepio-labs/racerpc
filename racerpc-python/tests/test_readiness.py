"""就绪状态快照测试，对齐 Java Readiness 与 Go server/Readiness。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import server as srv_mod

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _EchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py"})


class ReadinessTest(unittest.TestCase):
    def test_not_ready_before_start(self):
        """没 start 之前报 listener-not-bound，探针不会放流量进来。"""
        srv = srv_mod.Server(("127.0.0.1", 0))
        snap = srv.readiness()
        self.assertFalse(snap["ready"])
        self.assertFalse(snap["listening"])
        self.assertFalse(snap["draining"])
        self.assertEqual(snap["reason"], "listener-not-bound")
        self.assertFalse(srv.is_ready())

    def test_ready_after_start(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            snap = srv.readiness()
            self.assertTrue(snap["ready"])
            self.assertTrue(snap["listening"])
            self.assertFalse(snap["draining"])
            self.assertEqual(snap["reason"], "serving")
            self.assertEqual(snap["addr"], srv.actual_addr())
            self.assertTrue(srv.is_ready())
        finally:
            srv.stop()

    def test_not_ready_while_draining(self):
        """摘流瞬间就不再 ready，避免探针把新流量打进正在停机的实例。"""
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        srv._draining = True
        try:
            snap = srv.readiness()
            self.assertFalse(snap["ready"])
            self.assertTrue(snap["listening"])
            self.assertTrue(snap["draining"])
            self.assertEqual(snap["reason"], "draining")
            self.assertFalse(srv.is_ready())
        finally:
            srv.stop()

    def test_not_ready_after_stop(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        srv.stop()
        snap = srv.readiness()
        self.assertFalse(snap["ready"])
        self.assertFalse(snap["listening"])
        self.assertFalse(srv.is_ready())


if __name__ == "__main__":
    unittest.main()

