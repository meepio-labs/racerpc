"""客户端单连接在途上限：unary 与流共享配额，超限立即返回 LIMIT。"""
import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import frame
from racerpc import server as srv_mod
from racerpc.client import RpcError

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _BlockingHandler(srv_mod.Handler):
    def __init__(self, entered, release):
        self._entered = entered
        self._release = release

    def handle(self, param_types, param_bytes):
        self._entered.set()
        self._release.wait(5)
        return EchoResp(message="done", **{"from": "py-blocking"})


class _BlockedStreamHandler(srv_mod.StreamHandler):
    def __init__(self, entered, release):
        self._entered = entered
        self._release = release

    def handle(self, param_types, param_bytes, sender):
        self._entered.set()
        self._release.wait(5)
        sender.send(EchoResp(message="one", **{"from": "py-stream"}))
        sender.close()


class _EchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        return EchoResp(message="echo-ok", **{"from": "py"})


class ClientPendingLimitTest(unittest.TestCase):
    def test_unary_encode_failure_releases_pending_slot(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                c.set_max_pending(1)
                with self.assertRaises(frame.FrameTooLargeError):
                    c.call(SERVICE_KEY, "echo", [EchoReq(message="too-big")], EchoResp(),
                           metadata={"blob": "x" * (frame.MAX_ATTACH_LENGTH + 1)})
                self.assertFalse(c._pending, "encode failure leaked pending slot")

                resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="after")], EchoResp())
                self.assertEqual("echo-ok", resp.message)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_stream_encode_failure_releases_stream_registry(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                c.set_max_pending(1)
                with self.assertRaises(frame.FrameTooLargeError):
                    c.invoke_bidi_stream(
                        SERVICE_KEY, "echo", [EchoReq(message="too-big")], EchoResp,
                        metadata={"blob": "x" * (frame.MAX_ATTACH_LENGTH + 1)})
                self.assertFalse(c._streams, "encode failure leaked stream registration")

                resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="after")], EchoResp())
                self.assertEqual("echo-ok", resp.message)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_unary_rejects_over_pending_limit(self):
        entered = threading.Event()
        release = threading.Event()
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "blocking", _BlockingHandler(entered, release))
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                c.set_max_pending(1)
                first = {}

                def _first_call():
                    try:
                        first["resp"] = c.call(SERVICE_KEY, "blocking",
                                               [EchoReq(message="first")], EchoResp())
                    except Exception as exc:  # noqa: BLE001 - 测试需要记录任意异常
                        first["err"] = exc

                worker = threading.Thread(target=_first_call, daemon=True)
                worker.start()
                self.assertTrue(entered.wait(3), "first call did not reach server")

                start = time.time()
                with self.assertRaises(RpcError) as ctx:
                    c.call(SERVICE_KEY, "blocking", [EchoReq(message="second")], EchoResp())
                self.assertEqual("LIMIT", ctx.exception.code)
                self.assertLess(time.time() - start, 0.5, "over-limit call should fail fast")

                release.set()
                worker.join(5)
                self.assertIsNone(first.get("err"), first.get("err"))
                self.assertEqual("done", first["resp"].message)

                resp = c.call(SERVICE_KEY, "blocking", [EchoReq(message="third")], EchoResp())
                self.assertEqual("done", resp.message)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_stream_occupies_pending_slot(self):
        entered = threading.Event()
        release = threading.Event()
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register_stream(SERVICE_KEY, "blockedstream", _BlockedStreamHandler(entered, release))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                c.set_max_pending(1)
                received = []
                worker = threading.Thread(
                    target=lambda: self._drain_stream(c, received), daemon=True)
                worker.start()
                self.assertTrue(entered.wait(3), "stream did not reach server")

                with self.assertRaises(RpcError) as ctx:
                    c.call(SERVICE_KEY, "echo", [EchoReq(message="u")], EchoResp())
                self.assertEqual("LIMIT", ctx.exception.code)

                release.set()
                worker.join(5)
                self.assertEqual(["one"], received)
                self._wait_no_streams(c)
                resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="after")], EchoResp())
                self.assertEqual("echo-ok", resp.message)
            finally:
                c.close()
        finally:
            srv.stop()

    @staticmethod
    def _drain_stream(c, received):
        bs = c.invoke_bidi_stream(SERVICE_KEY, "blockedstream",
                                  [EchoReq(message="s")], EchoResp, timeout_millis=5000)
        while True:
            msg = bs.recv(timeout=5)
            if msg is None:
                break
            received.append(msg.message)

    def _wait_no_streams(self, c, timeout=2.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with c._streams_lock:
                if not c._streams:
                    return
            time.sleep(0.01)
        self.fail("client stream registry not cleaned up")


if __name__ == "__main__":
    unittest.main()
