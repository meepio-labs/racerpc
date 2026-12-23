"""Unit tests for cluster load-balance strategies."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq
from racerpc.loadbalance import (
    Endpoint, Invocation, new_load_balancer,
    LOAD_BALANCE_CONSISTENT_HASH, LOAD_BALANCE_LEAST_ACTIVE,
    LOAD_BALANCE_RANDOM,
)
from racerpc.registry import InstanceInfo


def endpoint(port, weight=1.0):
    return Endpoint(InstanceInfo(host="127.0.0.1", port=port, weight=weight), None)


class LoadBalanceTest(unittest.TestCase):
    def test_zero_weight_is_skipped_when_positive_weight_exists(self):
        endpoints = [endpoint(1, 0), endpoint(2, 1)]
        balancer = new_load_balancer(LOAD_BALANCE_RANDOM)
        for _ in range(200):
            self.assertEqual(1, balancer.select_index(endpoints, Invocation("svc", "echo", [])))

    def test_weighted_random_approximates_weights(self):
        endpoints = [endpoint(1, 1), endpoint(2, 3)]
        balancer = new_load_balancer(LOAD_BALANCE_RANDOM)
        first = sum(balancer.select_index(endpoints, Invocation("svc", "echo", [])) == 0
                    for _ in range(4000))
        self.assertGreater(first / 4000.0, 0.20)
        self.assertLess(first / 4000.0, 0.30)

    def test_least_active_prefers_idle_instance(self):
        endpoints = [endpoint(1), endpoint(2), endpoint(3)]
        balancer = new_load_balancer(LOAD_BALANCE_LEAST_ACTIVE)
        invocation = Invocation("svc", "query", [])
        balancer.on_call_start(endpoints[0], invocation)
        balancer.on_call_start(endpoints[0], invocation)
        balancer.on_call_start(endpoints[1], invocation)
        self.assertEqual(2, balancer.select_index(endpoints, invocation))
        balancer.on_call_end(endpoints[0], invocation)
        balancer.on_call_end(endpoints[0], invocation)
        balancer.on_call_end(endpoints[1], invocation)
        self.assertGreaterEqual(balancer.select_index(endpoints, invocation), 0)

    def test_consistent_hash_is_stable_across_order(self):
        endpoints = [endpoint(1), endpoint(2), endpoint(3)]
        balancer = new_load_balancer(LOAD_BALANCE_CONSISTENT_HASH)
        invocation = Invocation("svc", "query", [EchoReq(message="tenant-42")])
        first = balancer.select_index(endpoints, invocation)
        for _ in range(20):
            self.assertEqual(first, balancer.select_index(endpoints, invocation))
        reversed_endpoints = list(reversed(endpoints))
        self.assertEqual(2 - first, balancer.select_index(reversed_endpoints, invocation))


if __name__ == "__main__":
    unittest.main()
