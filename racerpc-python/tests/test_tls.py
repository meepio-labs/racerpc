"""Native TLS and mutual TLS self-loop."""
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod
from racerpc.tls import TlsConfig

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _Handler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "python-tls-server"})


class TlsSelfLoopTest(unittest.TestCase):
    def test_mutual_tls_unary_self_loop(self):
        server_tls, client_tls = self._tls_configs()
        srv = self._start_server(server_tls)
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port), tls_config=client_tls)
            try:
                resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="tls")], EchoResp())
                self.assertEqual("tls", resp.message)
                self.assertEqual("python-tls-server", getattr(resp, "from"))
            finally:
                c.close()
        finally:
            srv.stop()

    def test_tls_reconnect_reuses_tls_config(self):
        server_tls, client_tls = self._tls_configs()
        srv = self._start_server(server_tls)
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port), auto_reconnect=True,
                               reconnect_initial=0.02, reconnect_max=0.2,
                               tls_config=client_tls)
            try:
                self._call(c, "before")
                srv.disconnect_all()

                deadline = time.time() + 3
                last_err = None
                while time.time() < deadline:
                    try:
                        self._call(c, "after")
                        return
                    except Exception as e:
                        last_err = e
                    time.sleep(0.05)
                self.fail("TLS reconnect did not recover within 3s, lastErr=%r" % last_err)
            finally:
                c.close()
        finally:
            srv.stop()

    def _tls_configs(self):
        base = os.path.join(os.path.dirname(__file__), "..", "..", "testdata", "tls")
        server_tls = TlsConfig(
            cert_chain=os.path.join(base, "server.crt"),
            private_key=os.path.join(base, "server.key"),
            trust_cert=os.path.join(base, "ca.crt"),
            require_client_auth=True,
        )
        client_tls = TlsConfig(
            cert_chain=os.path.join(base, "client.crt"),
            private_key=os.path.join(base, "client.key"),
            trust_cert=os.path.join(base, "ca.crt"),
            server_name="localhost",
        )
        return server_tls, client_tls

    @staticmethod
    def _start_server(server_tls):
        srv = srv_mod.Server(("127.0.0.1", 0), tls_config=server_tls)
        srv.register(SERVICE_KEY, "echo", _Handler())
        srv.start()
        return srv

    @staticmethod
    def _call(client, message):
        resp = client.call(SERVICE_KEY, "echo", [EchoReq(message=message)], EchoResp())
        if resp.message != message or getattr(resp, "from") != "python-tls-server":
            raise AssertionError("unexpected response: %r" % resp)
        return resp


if __name__ == "__main__":
    unittest.main()
