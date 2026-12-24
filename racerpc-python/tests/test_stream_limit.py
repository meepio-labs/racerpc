"""流式请求占用服务/方法配额与全局 inflight，长流不得拖垮同进程其他接口。"""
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


class _GatedStreamHandler(srv_mod.StreamHandler):
    def __init__(self, gate, started):
        self._gate = gate
        self._started = started

    def handle(self, param_types, param_bytes, sender):
        self._started.set()
        self._gate.wait(5)
        sender.send(EchoResp(message="stream-done"))
        sender.close()


class StreamLimitTest(unittest.TestCase):
    def _start(self, configure):
        srv = srv_mod.Server(("127.0.0.1", 0))
        configure(srv)
        srv.start()
        return srv

    def test_stream_method_inflight_isolation(self):
        """方法配额被长流占满时，第二个流回 LIMIT，同服务 unary 仍可用。"""
        gate = threading.Event()
        started = threading.Event()

        def _configure(srv):
            srv.set_method_max_inflight(SERVICE_KEY, "ss", 1)
            srv.register_stream(SERVICE_KEY, "ss", _GatedStreamHandler(gate, started))
            srv.register(SERVICE_KEY, "fast", _FastHandler())

        srv = self._start(_configure)
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                first = c.invoke_bidi_stream(SERVICE_KEY, "ss", [EchoReq(message="s")],
                                             lambda: EchoResp(), timeout_millis=5000)
                self.assertTrue(started.wait(5), "stream handler never started")

                second = c.invoke_bidi_stream(SERVICE_KEY, "ss", [EchoReq(message="s")],
                                              lambda: EchoResp(), timeout_millis=5000)
                with self.assertRaises(RpcError) as ctx:
                    second.recv(timeout=2)
                self.assertTrue("LIMIT" in str(ctx.exception) or "server busy" in str(ctx.exception),
                                "second stream err=%s want LIMIT" % ctx.exception)

                fast = c.call(SERVICE_KEY, "fast", [EchoReq(message="f")], EchoResp())
                self.assertEqual(fast.message, "fast")

                gate.set()
                self.assertEqual(first.recv(timeout=2).message, "stream-done")
                self.assertIsNone(first.recv(timeout=2))
                self.assertEqual(srv._method_inflight.get(SERVICE_KEY + "#ss", 0), 0)
            finally:
                c.close()
        finally:
            gate.set()
            srv.stop()

    def test_stream_counts_toward_global_inflight(self):
        """流计入全局 inflight：上限 1 时挡住 unary，流结束后放行。"""
        gate = threading.Event()
        started = threading.Event()

        def _configure(srv):
            srv.set_max_inflight(1)
            srv.register_stream(SERVICE_KEY, "ss", _GatedStreamHandler(gate, started))
            srv.register(SERVICE_KEY, "fast", _FastHandler())

        srv = self._start(_configure)
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                stream = c.invoke_bidi_stream(SERVICE_KEY, "ss", [EchoReq(message="s")],
                                              lambda: EchoResp(), timeout_millis=5000)
                self.assertTrue(started.wait(5), "stream handler never started")
                self.assertEqual(srv.inflight(), 1)

                with self.assertRaises(RpcError) as ctx:
                    c.call(SERVICE_KEY, "fast", [EchoReq(message="f")], EchoResp())
                self.assertEqual(ctx.exception.code, "LIMIT")

                gate.set()
                self.assertEqual(stream.recv(timeout=2).message, "stream-done")
                self.assertIsNone(stream.recv(timeout=2))
                deadline = time.time() + 2
                while srv.inflight() != 0 and time.time() < deadline:
                    time.sleep(0.01)
                self.assertEqual(srv.inflight(), 0)
                self.assertEqual(
                    c.call(SERVICE_KEY, "fast", [EchoReq(message="f")], EchoResp()).message, "fast")
            finally:
                c.close()
        finally:
            gate.set()
            srv.stop()


if __name__ == "__main__":
    unittest.main()
