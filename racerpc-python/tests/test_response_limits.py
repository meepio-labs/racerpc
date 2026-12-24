"""Provider unary 成功响应编码失败时返回 SERIALIZE，并保持连接可用。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import frame
from racerpc import server as srv_mod
from racerpc.client import RpcError

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class ResponseLimitsTest(unittest.TestCase):
    def test_oversized_unary_response_returns_serialize_and_keeps_connection(self):
        srv = srv_mod.Server(("127.0.0.1", 0))

        class _TooLarge(srv_mod.Handler):
            def handle(self, param_types, param_bytes):
                return EchoResp(message="x" * (frame.MAX_BODY_LENGTH + 1))

        class _Echo(srv_mod.Handler):
            def handle(self, param_types, param_bytes):
                req = EchoReq()
                req.ParseFromString(param_bytes[0])
                return EchoResp(message=req.message, **{"from": "py"})

        srv.register(SERVICE_KEY, "too_large", _TooLarge())
        srv.register(SERVICE_KEY, "echo", _Echo())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                with self.assertRaises(RpcError) as raised:
                    c.call(SERVICE_KEY, "too_large", [EchoReq(message="x")],
                           EchoResp(), timeout=2.0)
                self.assertEqual(raised.exception.code, "SERIALIZE")
                self.assertIn("provider failed to encode response",
                              str(raised.exception))

                resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="after")],
                              EchoResp(), timeout=2.0)
                self.assertEqual(resp.message, "after")
            finally:
                c.close()
        finally:
            srv.shutdown(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
