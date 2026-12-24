"""服务/方法级并发上限，对齐 Java set_service_max_inflight/set_method_max_inflight。

慢方法只耗尽自己的配额，同进程其他方法仍可正常服务。
"""
import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod
from racerpc.client import RpcError

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _FastHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        return EchoResp(message="fast")


class MethodLimitTest(unittest.TestCase):
    def test_method_inflight_isolation(self):
        """slow 配额 1 被占满时返回 LIMIT，同服务 fast 不受影响。"""
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_method_max_inflight(SERVICE_KEY, "slow", 1)
        gate = threading.Event()
        started = threading.Event()

        class _Slow(srv_mod.Handler):
            def handle(self, pt, pb):
                started.set()
                gate.wait(5)
                return EchoResp(message="slow")

        srv.register(SERVICE_KEY, "slow", _Slow())
        srv.register(SERVICE_KEY, "fast", _FastHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                limit_cnt = [0]
                lock = threading.Lock()

                def _call():
                    try:
                        c.call(SERVICE_KEY, "slow", [EchoReq(message="x")], EchoResp())
                    except RpcError as e:
                        with lock:
                            if e.code == "LIMIT":
                                limit_cnt[0] += 1
                    except Exception:
                        pass

                threads = [threading.Thread(target=_call, daemon=True) for _ in range(5)]
                for t in threads:
                    t.start()
                self.assertTrue(started.wait(5), "slow handler never started")
                time.sleep(0.3)

                fast = c.call(SERVICE_KEY, "fast", [EchoReq(message="f")], EchoResp())
                self.assertEqual(fast.message, "fast")

                gate.set()
                for t in threads:
                    t.join(5)
                self.assertGreaterEqual(limit_cnt[0], 4, "limitCnt=%d want >=4" % limit_cnt[0])
                self.assertEqual(srv._method_inflight.get(SERVICE_KEY + "#slow", 0), 0)
            finally:
                gate.set()
                c.close()
        finally:
            srv.shutdown(timeout=2.0)

    def test_service_inflight_limit(self):
        """未配置方法上限时，同服务不同方法共享服务级配额。"""
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_service_max_inflight(SERVICE_KEY, 1)
        gate = threading.Event()
        started = threading.Event()

        class _Slow(srv_mod.Handler):
            def handle(self, pt, pb):
                started.set()
                gate.wait(5)
                return EchoResp(message="slow")

        srv.register(SERVICE_KEY, "slow", _Slow())
        srv.register(SERVICE_KEY, "fast", _FastHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                slow_result = []

                def _call_slow():
                    try:
                        slow_result.append(
                            c.call(SERVICE_KEY, "slow", [EchoReq()], EchoResp()))
                    except Exception as e:  # pragma: no cover - 失败时用于诊断
                        slow_result.append(e)

                worker = threading.Thread(target=_call_slow, daemon=True)
                worker.start()
                self.assertTrue(started.wait(5), "slow handler never started")
                with self.assertRaises(RpcError) as ctx:
                    c.call(SERVICE_KEY, "fast", [EchoReq()], EchoResp())
                self.assertEqual(ctx.exception.code, "LIMIT")

                gate.set()
                worker.join(5)
                self.assertIsInstance(slow_result[0], EchoResp)
                self.assertEqual(srv._service_inflight.get(SERVICE_KEY, 0), 0)
            finally:
                gate.set()
                c.close()
        finally:
            srv.shutdown(timeout=2.0)

    def test_invalid_limit_configuration(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        with self.assertRaises(ValueError):
            srv.set_service_max_inflight(" ", 1)
        with self.assertRaises(ValueError):
            srv.set_service_max_inflight(SERVICE_KEY, 0)
        with self.assertRaises(ValueError):
            srv.set_method_max_inflight(SERVICE_KEY, "", 1)
        with self.assertRaises(ValueError):
            srv.set_method_max_inflight(SERVICE_KEY, "a#b", 1)
        with self.assertRaises(ValueError):
            srv.set_method_max_inflight(SERVICE_KEY, "m", -1)


if __name__ == "__main__":
    unittest.main()
