"""客户端写超时：服务端停读时 unary 与流式发送必须尽快失败并断开连接。"""
import os
import socket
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


class _EchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        return EchoResp(message="echo", **{"from": "client-write-timeout"})


class _StalledServer:
    """接受连接但不读取，模拟停读服务端。"""

    def __init__(self):
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(4)
        self._listener.settimeout(5)
        self._accepted = threading.Event()
        self._stopped = threading.Event()
        self._peers = []
        self.addr = self._listener.getsockname()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self):
        while not self._stopped.is_set():
            try:
                peer, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            self._peers.append(peer)
            self._accepted.set()

    def wait_accepted(self, timeout=3.0):
        return self._accepted.wait(timeout)

    def close(self):
        self._stopped.set()
        try:
            self._listener.close()
        except OSError:
            pass
        for peer in self._peers:
            try:
                peer.close()
            except OSError:
                pass
        self._thread.join(2)


class ClientWriteTimeoutTest(unittest.TestCase):
    def test_default_and_disable(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.start()
        try:
            c = cli_mod.Client(srv.actual_addr(), auto_reconnect=False)
            try:
                self.assertEqual(c._write_timeout, cli_mod.DEFAULT_WRITE_TIMEOUT)
                c.set_write_timeout(0.5)
                self.assertEqual(c._write_timeout, 0.5)
                c.set_write_timeout(0)
                self.assertEqual(c._write_timeout, 0.0)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_quiet_connection_remains_usable(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            c = cli_mod.Client(srv.actual_addr(), auto_reconnect=False,
                               heartbeat_interval=0, write_timeout=0.1)
            try:
                for message in ("first", "after-idle"):
                    resp = c.call(SERVICE_KEY, "echo", [EchoReq(message=message)], EchoResp())
                    self.assertEqual("echo", resp.message)
                    time.sleep(0.25)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_unary_write_timeout_returns_network_error(self):
        stalled = _StalledServer()
        try:
            c = cli_mod.Client(stalled.addr, auto_reconnect=False, write_timeout=0.2)
            try:
                self.assertTrue(stalled.wait_accepted(), "client did not connect")
                start = time.time()
                with self.assertRaises(cli_mod.RpcError) as ctx:
                    c.call(SERVICE_KEY, "big",
                           [EchoReq(message="x" * (8 * 1024 * 1024))], EchoResp())
                self.assertEqual("NETWORK", ctx.exception.code)
                self.assertLess(time.time() - start, 4.0)
                self.assertFalse(c.is_reconnecting())
            finally:
                c.close()
        finally:
            stalled.close()

    def test_bidi_send_write_timeout_returns_network_error(self):
        stalled = _StalledServer()
        try:
            c = cli_mod.Client(stalled.addr, auto_reconnect=False, write_timeout=0.2)
            try:
                self.assertTrue(stalled.wait_accepted(), "client did not connect")
                stream = c.invoke_bidi_stream(SERVICE_KEY, "bigStream", [], EchoResp)
                start = time.time()
                with self.assertRaises(cli_mod.RpcError) as ctx:
                    stream.send(EchoReq(message="x" * (8 * 1024 * 1024)))
                self.assertEqual("NETWORK", ctx.exception.code)
                self.assertLess(time.time() - start, 4.0)
            finally:
                c.close()
        finally:
            stalled.close()


if __name__ == "__main__":
    unittest.main()
