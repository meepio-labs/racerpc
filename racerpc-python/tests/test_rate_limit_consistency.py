"""Provider 限流准入一致性：unary/STREAM_OPEN、方法级 key 与判定指标。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import metrics
from racerpc import client as cli_mod
from racerpc import server as srv_mod
from racerpc.client import RpcError
from racerpc.governance import TokenBucketRateLimiter

SERVICE_KEY = "default/ratelimit.PythonMetrics:1.0.0"
NO_LIMIT_SERVICE_KEY = "default/ratelimit.PythonNoLimiter:1.0.0"


class _EchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        return EchoResp(message="unary-ok")


class _OneMessageStream(srv_mod.StreamHandler):
    def handle(self, param_types, param_bytes, sender):
        sender.send(EchoResp(message="stream-ok"))
        sender.close()


def _metric_value(service, result):
    service_label = 'service="%s"' % service
    result_label = 'result="%s"' % result
    for line in metrics.render().decode("utf-8").splitlines():
        if (line.startswith("rpc_governance_ratelimit_total{") and
                service_label in line and result_label in line):
            return float(line.rsplit(" ", 1)[1])
    return 0.0


class RateLimitConsistencyTest(unittest.TestCase):
    def test_unary_and_stream_share_method_level_admission_contract(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.register_stream(SERVICE_KEY, "events", _OneMessageStream())
        limiter = TokenBucketRateLimiter(capacity=1, refill_per_sec=0)
        srv.set_rate_limiter(
            limiter, lambda service_key, method_name: service_key + "#" + method_name)
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                first = c.call(
                    SERVICE_KEY, "echo", [EchoReq(message="first")], EchoResp())
                self.assertEqual("unary-ok", first.message)
                with self.assertRaises(RpcError) as denied:
                    c.call(
                        SERVICE_KEY, "echo", [EchoReq(message="second")], EchoResp())
                self.assertEqual("LIMIT", denied.exception.code)

                first_stream = c.invoke_bidi_stream(
                    SERVICE_KEY, "events", [EchoReq(message="first")],
                    lambda: EchoResp(), timeout_millis=2000)
                self.assertEqual("stream-ok", first_stream.recv(timeout=2).message)
                self.assertIsNone(first_stream.recv(timeout=2))

                second_stream = c.invoke_bidi_stream(
                    SERVICE_KEY, "events", [EchoReq(message="second")],
                    lambda: EchoResp(), timeout_millis=2000)
                with self.assertRaises(RpcError) as stream_denied:
                    second_stream.recv(timeout=2)
                self.assertIn("LIMIT", str(stream_denied.exception))
            finally:
                c.close()
        finally:
            srv.stop()

        self.assertEqual(2.0, _metric_value(SERVICE_KEY, "allow"))
        self.assertEqual(2.0, _metric_value(SERVICE_KEY, "limit"))

    def test_no_limiter_does_not_emit_allow_decision(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(NO_LIMIT_SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                resp = c.call(
                    NO_LIMIT_SERVICE_KEY, "echo", [EchoReq(message="ok")], EchoResp())
                self.assertEqual("unary-ok", resp.message)
            finally:
                c.close()
        finally:
            srv.stop()

        self.assertEqual(0.0, _metric_value(NO_LIMIT_SERVICE_KEY, "allow"))
        self.assertEqual(0.0, _metric_value(NO_LIMIT_SERVICE_KEY, "limit"))


if __name__ == "__main__":
    unittest.main()
