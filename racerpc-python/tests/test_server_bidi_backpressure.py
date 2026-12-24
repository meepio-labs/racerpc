"""Python Provider 双向流入站队列上限测试。"""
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

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _UnaryEchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-server"})


class _SlowBidiHandler(srv_mod.BidiStreamHandler):
    def __init__(self, started, release, observed):
        self._started = started
        self._release = release
        self._observed = observed

    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        self._started.set()
        self._release.wait(5)
        try:
            for _ in range(8):
                if recv.recv(timeout=2) is None:
                    return
        except Exception as exc:
            self._observed.append(exc)


class ServerBidiBackpressureTest(unittest.TestCase):
    def test_overflow_resets_only_the_stream(self):
        started = threading.Event()
        release = threading.Event()
        observed = []
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _UnaryEchoHandler())
        srv.register_bidi_stream(
            SERVICE_KEY, "slow", _SlowBidiHandler(started, release, observed))
        srv.set_bidi_recv_queue(2)
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                bs = c.invoke_bidi_stream(SERVICE_KEY, "slow", [],
                                          lambda: EchoResp())
                self.assertTrue(started.wait(2), "bidi handler never started")
                for i in range(20):
                    bs.send(EchoReq(message="m%d" % i))

                resp = c.call(SERVICE_KEY, "echo",
                              [EchoReq(message="still-ok")], EchoResp())
                self.assertEqual("still-ok", resp.message)

                with self.assertRaises(cli_mod.RpcError) as raised:
                    bs.recv(timeout=3)
                self.assertEqual("LIMIT", raised.exception.code)
                self.assertIn("bidi receive queue full", str(raised.exception))

                release.set()
                deadline = time.time() + 2
                while not observed and time.time() < deadline:
                    time.sleep(0.02)
                self.assertTrue(observed, "provider Recv did not observe overflow")
                self.assertIn("bidi receive queue full", str(observed[0]))
            finally:
                release.set()
                c.close()
        finally:
            srv.stop()


class _BlockingBidiHandler(srv_mod.BidiStreamHandler):
    """先阻塞，再逐条 recv，直到读完或收到溢出错误。"""

    def __init__(self, started, release, observed):
        self._started = started
        self._release = release
        self._observed = observed

    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        self._started.set()
        self._release.wait(5)
        while True:
            try:
                if recv.recv(timeout=1) is None:
                    return
            except Exception as exc:
                self._observed.append(exc)
                return


class ServerBidiByteBudgetTest(unittest.TestCase):
    def test_byte_overflow_resets_only_the_stream(self):
        started = threading.Event()
        release = threading.Event()
        observed = []
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _UnaryEchoHandler())
        srv.register_bidi_stream(
            SERVICE_KEY, "slow", _BlockingBidiHandler(started, release, observed))
        # 默认 64 条上限不动，只把字节预算收到约两条报文。
        srv.set_bidi_recv_buffer_bytes(120)
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                bs = c.invoke_bidi_stream(SERVICE_KEY, "slow", [],
                                          lambda: EchoResp())
                self.assertTrue(started.wait(2), "bidi handler never started")
                payload = "x" * 40
                for _ in range(20):
                    bs.send(EchoReq(message=payload))

                resp = c.call(SERVICE_KEY, "echo",
                              [EchoReq(message="still-ok")], EchoResp())
                self.assertEqual("still-ok", resp.message)

                with self.assertRaises(cli_mod.RpcError) as raised:
                    bs.recv(timeout=3)
                self.assertEqual("LIMIT", raised.exception.code)
                self.assertIn("bidi receive buffer full", str(raised.exception))

                release.set()
                deadline = time.time() + 2
                while not observed and time.time() < deadline:
                    time.sleep(0.02)
                self.assertTrue(observed,
                                "provider Recv did not observe overflow")
                self.assertIn("bidi receive buffer full", str(observed[0]))
            finally:
                release.set()
                c.close()
        finally:
            srv.stop()

    def test_buffer_budget_rejects_non_positive(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        for bad in (0, -1):
            with self.assertRaises(ValueError):
                srv.set_bidi_recv_buffer_bytes(bad)


if __name__ == "__main__":
    unittest.main()
