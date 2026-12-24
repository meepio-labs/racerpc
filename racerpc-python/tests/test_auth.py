"""调用方认证与授权：unary / 流式拒绝路径，以及客户端 metadata 透传。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod

SERVICE_KEY = "default/demo.AuthService:1.0.0"


class _EchoHandler(srv_mod.Handler):
    def __init__(self, state):
        self._state = state

    def handle(self, param_types, param_bytes):
        self._state["calls"] += 1
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-server"})


class _StreamHandler(srv_mod.StreamHandler):
    def __init__(self, state):
        self._state = state

    def handle(self, param_types, param_bytes, sender):
        self._state["calls"] += 1
        sender.send(EchoResp(message="stream", **{"from": "py-server"}))
        sender.close()


def _start_auth_server(testcase, policy=None):
    state = {"calls": 0}
    srv = srv_mod.Server(("127.0.0.1", 0))
    srv.register(SERVICE_KEY, "echo", _EchoHandler(state))
    srv.register_stream(SERVICE_KEY, "stream", _StreamHandler(state))

    def authenticate(req):
        if req["token"] == "token-a":
            return "alice"
        raise ValueError("invalid authToken" if req["token"] else "missing authToken")

    srv.set_authenticator(authenticate)
    if policy is not None:
        srv.set_access_policy(policy)
    srv.start()
    testcase.addCleanup(srv.stop)
    return srv, state


def _client(srv, metadata=None):
    host, port = srv.actual_addr()
    return cli_mod.Client((host, port), metadata=metadata)


class AuthTest(unittest.TestCase):
    def test_missing_token_is_unauthorized(self):
        srv, state = _start_auth_server(self)
        c = _client(srv)
        try:
            with self.assertRaises(cli_mod.RpcError) as ctx:
                c.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
            self.assertEqual("UNAUTHORIZED", ctx.exception.code)
            self.assertEqual(0, state["calls"])
            self.assertTrue(srv.is_authentication_enabled())
        finally:
            c.close()

    def test_invalid_token_is_unauthorized(self):
        srv, _ = _start_auth_server(self)
        c = _client(srv, {"authToken": "bad-token"})
        try:
            with self.assertRaises(cli_mod.RpcError) as ctx:
                c.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
            self.assertEqual("UNAUTHORIZED", ctx.exception.code)
        finally:
            c.close()

    def test_policy_denial_is_forbidden(self):
        srv, state = _start_auth_server(
            self, lambda principal, req: principal == "alice" and
            req["service_key"] != SERVICE_KEY)
        c = _client(srv, {"authToken": "token-a"})
        try:
            with self.assertRaises(cli_mod.RpcError) as ctx:
                c.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
            self.assertEqual("FORBIDDEN", ctx.exception.code)
            self.assertEqual(0, state["calls"])
        finally:
            c.close()

    def test_allowed_call_cannot_spoof_route_keys(self):
        srv, state = _start_auth_server(
            self, lambda principal, req: principal == "alice" and
            req["caller"] == "app-a" and req["service_key"] == SERVICE_KEY)
        c = _client(srv, {
            "authToken": "token-a",
            "caller": "app-a",
            "serviceKey": "spoofed/other.Service:9.9.9",
        })
        try:
            resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
            self.assertEqual("hi", resp.message)
            self.assertEqual(1, state["calls"])

            c.set_metadata({"authToken": "token-a"})
            self.assertEqual({"authToken": "token-a"}, c.metadata())
        finally:
            c.close()

    def test_stream_open_rejected_before_handler(self):
        srv, state = _start_auth_server(self)
        c = _client(srv)
        try:
            bs = c.invoke_bidi_stream(SERVICE_KEY, "stream", [], EchoResp)
            with self.assertRaises(cli_mod.RpcError) as ctx:
                bs.recv(timeout=2)
            self.assertIn("UNAUTHORIZED", str(ctx.exception))
            self.assertEqual(0, state["calls"])
        finally:
            c.close()


if __name__ == "__main__":
    unittest.main()
