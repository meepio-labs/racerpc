"""bidi / client-streaming / server-streaming 自闭环测试。
对齐 Go bidistream_test.go / Node stream.test.js 的三个场景。"""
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


class _BidiEchoHandler(srv_mod.BidiStreamHandler):
    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        while True:
            msg = recv.recv()
            if msg is None:  # client CloseSend
                break
            sender.send(EchoResp(message=msg.message, **{"from": "bidi-echo"}))
        sender.close()


class _ClientStreamSumHandler(srv_mod.BidiStreamHandler):
    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        count = 0
        while True:
            msg = recv.recv()
            if msg is None:
                break
            count += 1
        sender.send(EchoResp(message=str(count), **{"from": "client-stream-sum"}))
        sender.close()


class _ServerStreamHandler(srv_mod.StreamHandler):
    def handle(self, param_types, param_bytes, sender):
        for m in ("s1", "s2", "s3"):
            sender.send(EchoResp(message=m, **{"from": "server-stream"}))
        sender.close()


class _SlowStreamHandler(srv_mod.StreamHandler):
    """客户端 RST 后应停止推送的慢流。"""

    def __init__(self, cancelled, after_cancel):
        self._cancelled = cancelled
        self._after_cancel = after_cancel

    def handle(self, param_types, param_bytes, sender):
        for i in range(500):
            if sender.is_cancelled():
                self._cancelled.set()
                try:
                    sender.send(EchoResp(message="late", **{"from": "slow"}))
                except srv_mod.StreamClosedError as e:
                    self._after_cancel.append(e)
                return
            sender.send(EchoResp(message=str(i), **{"from": "slow"}))
            time.sleep(0.01)
        sender.close()


class _HoldBidiHandler(srv_mod.BidiStreamHandler):
    """等在 recv 上的 bidi handler，客户端 RST 后应被唤醒并拿到错误。"""

    def __init__(self, observed):
        self._observed = observed

    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        try:
            while True:
                if recv.recv(timeout=5) is None:
                    break
        except Exception as e:
            self._observed.append(e)
        finally:
            sender.close()


class BidiSelfLoopTest(unittest.TestCase):
    def _start(self, register):
        srv = srv_mod.Server(("127.0.0.1", 0))
        register(srv)
        srv.start()
        return srv

    def test_py_bidi_self_loop(self):
        srv = self._start(lambda s: s.register_bidi_stream(
            SERVICE_KEY, "bidiEcho", _BidiEchoHandler()))
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                bs = c.invoke_bidi_stream(SERVICE_KEY, "bidiEcho", [],
                                          lambda: EchoResp(), timeout_millis=5000)
                for m in ("m1", "m2", "m3"):
                    bs.send(EchoReq(message=m))
                    resp = bs.recv(timeout=2)
                    self.assertEqual(resp.message, m)
                    self.assertEqual(getattr(resp, "from"), "bidi-echo")
                bs.close_send()
                self.assertIsNone(bs.recv(timeout=2))  # EOF
            finally:
                c.close()
        finally:
            srv.stop()

    def test_py_client_stream_self_loop(self):
        srv = self._start(lambda s: s.register_bidi_stream(
            SERVICE_KEY, "sum", _ClientStreamSumHandler()))
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                bs = c.invoke_bidi_stream(SERVICE_KEY, "sum", [],
                                          lambda: EchoResp(), timeout_millis=5000)
                for _ in range(3):
                    bs.send(EchoReq(message="x"))
                bs.close_send()
                resp = bs.recv(timeout=2)
                self.assertEqual(getattr(resp, "from"), "client-stream-sum")
                self.assertEqual(resp.message, "3")
                self.assertIsNone(bs.recv(timeout=2))  # EOF
            finally:
                c.close()
        finally:
            srv.stop()

    def test_py_server_stream_self_loop(self):
        # server-streaming 也走 invoke_bidi_stream 客户端 API：只 recv 不 send
        srv = self._start(lambda s: s.register_stream(
            SERVICE_KEY, "ss", _ServerStreamHandler()))
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                bs = c.invoke_bidi_stream(SERVICE_KEY, "ss",
                                          [EchoReq(message="go")],
                                          lambda: EchoResp(), timeout_millis=5000)
                got = []
                while True:
                    r = bs.recv(timeout=2)
                    if r is None:
                        break
                    got.append(r.message)
                self.assertEqual(got, ["s1", "s2", "s3"])
            finally:
                c.close()
        finally:
            srv.stop()

    def test_py_server_stream_cancelled_by_client_reset(self):
        cancelled = threading.Event()
        after_cancel = []
        srv = self._start(lambda s: s.register_stream(
            SERVICE_KEY, "slow", _SlowStreamHandler(cancelled, after_cancel)))
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                bs = c.invoke_bidi_stream(SERVICE_KEY, "slow", [EchoReq(message="go")],
                                          lambda: EchoResp(), timeout_millis=5000)
                self.assertIsNotNone(bs.recv(timeout=2))
                bs.close()
                self.assertTrue(cancelled.wait(3), "provider did not observe cancellation")
                self.assertTrue(after_cancel, "send after cancel should fail")
                self.assertIsInstance(after_cancel[0], srv_mod.StreamClosedError)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_py_bidi_handler_observes_client_reset(self):
        observed = []
        srv = self._start(lambda s: s.register_bidi_stream(
            SERVICE_KEY, "hold", _HoldBidiHandler(observed)))
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                bs = c.invoke_bidi_stream(SERVICE_KEY, "hold", [],
                                          lambda: EchoResp(), timeout_millis=5000)
                bs.close()
                deadline = time.time() + 3
                while not observed and time.time() < deadline:
                    time.sleep(0.02)
                self.assertTrue(observed, "bidi handler was not woken up by client reset")
                self.assertIn("client cancelled", str(observed[0]))
            finally:
                c.close()
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main()
