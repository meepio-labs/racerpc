"""Provider inbound connection cap tests."""
import os
import socket
import sys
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
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py"})


class ConnectionLimitTest(unittest.TestCase):
    def _wait_active(self, srv, expected, timeout=2.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with srv._conns_lock:
                active = srv._active_connections
            if active == expected:
                return
            time.sleep(0.01)
        self.fail("active connections=%d, want %d" % (active, expected))

    def test_rejects_connections_over_limit(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_max_connections(1)
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            first = cli_mod.Client((host, port))
            try:
                resp = first.call(SERVICE_KEY, "echo", [EchoReq(message="first")], EchoResp())
                self.assertEqual(resp.message, "first")

                extra = socket.create_connection((host, port), timeout=2)
                extra.settimeout(2)
                try:
                    self.assertEqual(extra.recv(1), b"")
                finally:
                    extra.close()

                resp = first.call(SERVICE_KEY, "echo", [EchoReq(message="alive")], EchoResp())
                self.assertEqual(resp.message, "alive")
            finally:
                first.close()
            self._wait_active(srv, 0)

            second = cli_mod.Client((host, port))
            try:
                resp = second.call(SERVICE_KEY, "echo", [EchoReq(message="second")], EchoResp())
                self.assertEqual(resp.message, "second")
            finally:
                second.close()
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main()
