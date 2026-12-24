"""Python 治理测试，对齐 Go governance_test.go 的 7 个用例。"""
import time
import unittest

from racerpc.client import RpcError
from racerpc.governance import (
    TokenBucketRateLimiter,
    SlidingWindowCircuitBreaker,
    CircuitState,
    CallOptions,
    invoke_with_governance,
    CircuitOpenError,
    GovernanceError,
)


class TestTokenBucket(unittest.TestCase):
    def test_rejects_when_exhausted(self):
        rl = TokenBucketRateLimiter(capacity=2, refill_per_sec=1)
        self.assertTrue(rl.try_acquire("k", 1))
        self.assertTrue(rl.try_acquire("k", 1))
        self.assertFalse(rl.try_acquire("k", 1))

    def test_refills(self):
        rl = TokenBucketRateLimiter(capacity=1, refill_per_sec=100)
        self.assertTrue(rl.try_acquire("k", 1))
        self.assertFalse(rl.try_acquire("k", 1))
        time.sleep(0.05)  # 50ms 应补充 ~5 个
        self.assertTrue(rl.try_acquire("k", 1))


class TestCircuitBreaker(unittest.TestCase):
    def _breaker(self):
        return SlidingWindowCircuitBreaker(
            error_rate_threshold=0.5, window_size=10.0,
            cooldown=0.2, min_requests=2)

    def test_open_and_recover(self):
        cb = self._breaker()
        cb.on_error("k")  # 1/1 err, 但 min_requests=2 不开路
        cb.on_error("k")  # 2/2 err >=0.5, 开路
        self.assertEqual(cb.state("k"), CircuitState.OPEN)
        self.assertFalse(cb.allow_request("k"))
        time.sleep(0.25)  # 过冷却
        self.assertTrue(cb.allow_request("k"))  # HALF_OPEN 放行探测
        cb.on_success("k")
        self.assertEqual(cb.state("k"), CircuitState.CLOSED)

    def test_half_open_ignored_error_allows_next_probe(self):
        cb = SlidingWindowCircuitBreaker(
            error_rate_threshold=0.5, window_size=10.0,
            cooldown=0.03, min_requests=1)
        cb.on_error("k")
        time.sleep(0.06)
        self.assertTrue(cb.allow_request("k"))
        cb.on_ignored("k")
        self.assertEqual(cb.state("k"), CircuitState.OPEN)
        self.assertTrue(cb.allow_request("k"),
                        "elapsed cooldown should allow another probe")

    def test_half_open_fail_reopens(self):
        cb = self._breaker()
        cb.on_error("k")
        cb.on_error("k")
        self.assertEqual(cb.state("k"), CircuitState.OPEN)
        time.sleep(0.25)
        self.assertTrue(cb.allow_request("k"))  # HALF_OPEN
        cb.on_error("k")  # 探测失败，重回 OPEN
        self.assertEqual(cb.state("k"), CircuitState.OPEN)


class TestRetry(unittest.TestCase):
    def test_succeeds_on_retry(self):
        calls = {"n": 0}

        def call(timeout=None):
            calls["n"] += 1
            if calls["n"] < 2:
                raise RpcError("NETWORK", "reset")
            return "ok"

        opts = CallOptions(timeout=2.0, retries=2, retry_interval=0.0,
                           idempotent=True)
        result = invoke_with_governance("k", opts, call)
        self.assertEqual(result, "ok")
        self.assertEqual(calls["n"], 2)

    def test_exhausted(self):
        calls = {"n": 0}

        def call(timeout=None):
            calls["n"] += 1
            raise RpcError("TIMEOUT", "slow")

        opts = CallOptions(timeout=2.0, retries=1, retry_interval=0.0,
                           idempotent=True)
        with self.assertRaises(GovernanceError):
            invoke_with_governance("k", opts, call)
        self.assertEqual(calls["n"], 2)

    def test_passes_remaining_budget_to_each_attempt(self):
        budgets = []

        def call(timeout=None):
            budgets.append(timeout)
            if len(budgets) == 1:
                raise RpcError("NETWORK", "reset")
            return "ok"

        opts = CallOptions(timeout=2.0, retries=1, retry_interval=0.0,
                           idempotent=True)
        self.assertEqual("ok", invoke_with_governance("k", opts, call))
        self.assertEqual(2, len(budgets))
        self.assertIsNotNone(budgets[0])
        self.assertGreater(budgets[0], 0)
        self.assertLessEqual(budgets[0], 2.0)
        self.assertGreater(budgets[1], 0)
        self.assertLessEqual(budgets[1], budgets[0], "retry only receives the remaining budget")

    def test_stops_retrying_when_budget_is_spent(self):
        calls = {"n": 0}

        def call(timeout=None):
            calls["n"] += 1
            time.sleep(0.05)
            raise RpcError("TIMEOUT", "slow")

        opts = CallOptions(timeout=0.03, retries=4, retry_interval=0.0,
                           idempotent=True)
        with self.assertRaises(GovernanceError):
            invoke_with_governance("k", opts, call)
        self.assertEqual(calls["n"], 1)


class TestRetryPolicy(unittest.TestCase):
    def test_non_idempotent_call_is_not_retried(self):
        calls = {"n": 0}

        def call(timeout=None):
            calls["n"] += 1
            raise RpcError("NETWORK", "reset")

        opts = CallOptions(timeout=2.0, retries=3)
        with self.assertRaises(GovernanceError):
            invoke_with_governance("k", opts, call)
        self.assertEqual(calls["n"], 1)

    def test_business_error_is_not_retried(self):
        calls = {"n": 0}

        def call(timeout=None):
            calls["n"] += 1
            raise RpcError("BAD_REQUEST", "invalid")

        opts = CallOptions(timeout=2.0, retries=3, idempotent=True)
        with self.assertRaises(GovernanceError):
            invoke_with_governance("k", opts, call)
        self.assertEqual(calls["n"], 1)

    def test_circuit_records_one_sample_per_logical_call(self):
        cb = SlidingWindowCircuitBreaker(0.5, 10.0, 10.0, 2)
        calls = {"n": 0}

        def call(timeout=None):
            calls["n"] += 1
            raise RpcError("NETWORK", "reset")

        opts = CallOptions(timeout=2.0, retries=2, idempotent=True,
                           circuit_breaker=cb)
        with self.assertRaises(GovernanceError):
            invoke_with_governance("k", opts, call)
        self.assertEqual(calls["n"], 3)
        self.assertEqual(cb.state("k"), CircuitState.CLOSED,
                         "retry attempts must not each become a sample")


class TestCircuitSamples(unittest.TestCase):
    def test_samples_only_configured_final_errors(self):
        cb = SlidingWindowCircuitBreaker(0.5, 10.0, 10.0, 1)

        def business_error(timeout=None):
            raise RpcError("BAD_REQUEST", "invalid request")

        with self.assertRaises(GovernanceError):
            invoke_with_governance(
                "k", CallOptions(timeout=2.0, circuit_breaker=cb), business_error)
        self.assertEqual(cb.state("k"), CircuitState.CLOSED,
                         "an unconfigured final error must remain outside samples")

        def limited(timeout=None):
            raise RpcError("LIMIT", "provider busy")

        with self.assertRaises(GovernanceError):
            invoke_with_governance(
                "k", CallOptions(timeout=2.0, record_on=["LIMIT"],
                                 circuit_breaker=cb), limited)
        self.assertEqual(cb.state("k"), CircuitState.OPEN,
                         "an explicitly configured final error should open the circuit")


class TestInvokeShortCircuitsOnOpenCircuit(unittest.TestCase):
    def test_short_circuit(self):
        cb = SlidingWindowCircuitBreaker(0.5, 10.0, 10.0, 2)
        cb.on_error("k")
        cb.on_error("k")
        self.assertEqual(cb.state("k"), CircuitState.OPEN)

        calls = {"n": 0}

        def call(timeout=None):
            calls["n"] += 1
            return "should-not-reach"

        opts = CallOptions(timeout=2.0, retries=3, circuit_breaker=cb)
        with self.assertRaises(CircuitOpenError):
            invoke_with_governance("k", opts, call)
        self.assertEqual(calls["n"], 0)


if __name__ == "__main__":
    unittest.main()
