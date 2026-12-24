"""连接自动重连测试：默认开启重连，显式关闭后不再恢复。"""
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _Handler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-reconnect"})


class ReconnectTest(unittest.TestCase):
    def test_auto_reconnect_recovers(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _Handler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port),
                               reconnect_initial=0.02, reconnect_max=0.2)
            try:
                resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
                self.assertEqual("py-reconnect", getattr(resp, "from"))

                # 强制断开所有 client 连接
                srv.disconnect_all()

                # 轮询等待重连恢复：最多 3s
                deadline = time.time() + 3
                last_err = None
                while time.time() < deadline:
                    try:
                        r = c.call(SERVICE_KEY, "echo", [EchoReq(message="again")], EchoResp())
                        if getattr(r, "from") == "py-reconnect":
                            return
                    except Exception as e:
                        last_err = e
                    time.sleep(0.05)
                self.fail("reconnect did not recover within 3s, lastErr=%r" % last_err)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_close_does_not_reconnect(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _Handler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port), auto_reconnect=True,
                               reconnect_initial=0.02, reconnect_max=0.1)
            c.close()
            self.assertFalse(c.is_reconnecting())
        finally:
            srv.stop()

    def test_reconnect_can_be_disabled(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _Handler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port), auto_reconnect=False,
                               reconnect_initial=0.02, reconnect_max=0.1)
            try:
                first = c.call(SERVICE_KEY, "echo", [EchoReq(message="before")], EchoResp())
                self.assertEqual("py-reconnect", getattr(first, "from"))
                srv.disconnect_all()
                deadline = time.time() + 1.0
                last_err = None
                while time.time() < deadline:
                    try:
                        c.call(SERVICE_KEY, "echo", [EchoReq(message="after")], EchoResp())
                    except cli_mod.RpcError as e:
                        last_err = e
                        self.assertFalse(c.is_reconnecting())
                        self.assertEqual("NETWORK", e.code)
                        return
                    time.sleep(0.02)
                self.fail("connection loss was not observed after reconnect was disabled: %r"
                          % last_err)
            finally:
                c.close()
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main()
