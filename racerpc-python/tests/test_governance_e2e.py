"""治理端到端：Python server 限流（容量1） + Python client 熔断。
验证 Provider 限流→Consumer 收到 LIMIT→熔断开路→第四次短路。
对齐 Go governance_e2e_test.go。
"""
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod
from racerpc.governance import (
    TokenBucketRateLimiter,
    SlidingWindowCircuitBreaker,
    CircuitState,
    CallOptions,
)
from racerpc.client_governance import call_with_governance
from racerpc.client import RpcError

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _Handler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-server"})


class _SlowHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        time.sleep(0.3)
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-slow"})


class GovernanceE2E(unittest.TestCase):
    def test_provider_limit_then_consumer_circuit(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _Handler())
        # 容量1，不补充：第一个放行，后续限流
        srv.set_rate_limiter(TokenBucketRateLimiter(capacity=1, refill_per_sec=0))
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                cb = SlidingWindowCircuitBreaker(
                    error_rate_threshold=0.5, window_size=10.0,
                    cooldown=10.0, min_requests=2)
                opts = CallOptions(timeout=2.0, retries=0, record_on=["LIMIT"],
                               circuit_breaker=cb)

                # 第一次成功（消耗唯一令牌）
                r1 = call_with_governance(
                    c, SERVICE_KEY, SERVICE_KEY, "echo",
                    [EchoReq(message="hi")], EchoResp(), opts)
                self.assertEqual("hi", r1.message)

                # 第二次被限流→LIMIT→熔断记一次错误（total=2, errors=1, 错误率0.5>=0.5→开路）
                with self.assertRaises(RpcError) as ctx:
                    call_with_governance(
                        c, SERVICE_KEY, SERVICE_KEY, "echo",
                        [EchoReq(message="hi")], EchoResp(), opts)
                self.assertEqual("LIMIT", ctx.exception.code)
                self.assertEqual(cb.state(SERVICE_KEY), CircuitState.OPEN)

                # 第三次：熔断开路，直接短路，不应再发请求
                with self.assertRaises(Exception):
                    call_with_governance(
                        c, SERVICE_KEY, SERVICE_KEY, "echo",
                        [EchoReq(message="hi")], EchoResp(), opts)
                self.assertEqual(cb.state(SERVICE_KEY), CircuitState.OPEN)
            finally:
                c.close()
        finally:
            srv.stop()

    def test_client_overall_timeout_caps_each_attempt(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "slow", _SlowHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                opts = CallOptions(timeout=0.15, retries=5, retry_interval=0.0, idempotent=True)
                started = time.monotonic()
                with self.assertRaises(TimeoutError):
                    call_with_governance(
                        c, SERVICE_KEY, SERVICE_KEY, "slow",
                        [EchoReq(message="x")], EchoResp(), opts)
                elapsed = time.monotonic() - started
                self.assertLess(elapsed, 0.7, "overall timeout bounds all attempts")
            finally:
                c.close()
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main()
