"""链路追踪钩子：客户端/服务端 span 回调与 traceId/spanId 透传。"""
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod
from racerpc import tracing

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _Span:
    def __init__(self, name, trace_id, span_id):
        self.name = name
        self.trace_id = trace_id
        self.span_id = span_id
        self.error = None
        self.ended = 0

    def end(self, error=None):
        self.ended += 1
        self.error = error


class RecordingTracer:
    def __init__(self):
        self.spans = []
        self._lock = threading.Lock()

    def start_span(self, name, trace_id, span_id):
        span = _Span(name, trace_id, span_id)
        with self._lock:
            self.spans.append(span)
        return span


class _EchoHandler(srv_mod.Handler):
    def __init__(self, seen, fail=False):
        self._seen = seen
        self._fail = fail

    def handle_with_context(self, ctx, param_types, param_bytes):
        self._seen["trace_id"] = ctx.trace_id
        self._seen["span_id"] = ctx.span_id
        if self._fail:
            raise RuntimeError("handler boom")
        return EchoResp(message="ok", **{"from": "py-server"})


def _start_server(seen, fail=False, tracer=None):
    srv = srv_mod.Server(("127.0.0.1", 0), tracer=tracer)
    srv.register(SERVICE_KEY, "echo", _EchoHandler(seen, fail=fail))
    srv.start()
    return srv


class TracingTest(unittest.TestCase):
    def test_client_creates_and_propagates_ids(self):
        seen = {}
        srv = _start_server(seen)
        self.addCleanup(srv.stop)
        tracer = RecordingTracer()
        cli = cli_mod.Client(srv.actual_addr(), tracer=tracer)
        self.addCleanup(cli.close)

        cli.call(SERVICE_KEY, "echo", [EchoReq(message="hi")])

        self.assertEqual(1, len(tracer.spans))
        span = tracer.spans[0]
        self.assertEqual(SERVICE_KEY + "#echo", span.name)
        self.assertEqual(32, len(span.trace_id))
        self.assertEqual(16, len(span.span_id))
        self.assertEqual(1, span.ended)
        self.assertIsNone(span.error)
        # traceId/spanId 跨端一致：provider 沿用上游写入的值。
        self.assertEqual(span.trace_id, seen["trace_id"])
        self.assertEqual(span.span_id, seen["span_id"])

    def test_client_keeps_upstream_ids(self):
        seen = {}
        srv = _start_server(seen)
        self.addCleanup(srv.stop)
        tracer = RecordingTracer()
        cli = cli_mod.Client(srv.actual_addr(), tracer=tracer)
        self.addCleanup(cli.close)

        cli.call(SERVICE_KEY, "echo", [EchoReq(message="hi")],
                 metadata={"traceId": "upstream-trace", "spanId": "upstream-span"})

        span = tracer.spans[0]
        self.assertEqual("upstream-trace", span.trace_id)
        self.assertEqual("upstream-span", span.span_id)
        self.assertEqual("upstream-trace", seen["trace_id"])

    def test_client_records_call_error(self):
        seen = {}
        srv = _start_server(seen, fail=True)
        self.addCleanup(srv.stop)
        tracer = RecordingTracer()
        cli = cli_mod.Client(srv.actual_addr(), tracer=tracer)
        self.addCleanup(cli.close)

        with self.assertRaises(cli_mod.RpcError):
            cli.call(SERVICE_KEY, "echo", [EchoReq(message="hi")])

        span = tracer.spans[0]
        self.assertEqual(1, span.ended)
        self.assertIsNotNone(span.error)

    def test_without_tracer_still_propagates_trace_id(self):
        seen = {}
        srv = _start_server(seen)
        self.addCleanup(srv.stop)
        cli = cli_mod.Client(srv.actual_addr())
        self.addCleanup(cli.close)

        cli.call(SERVICE_KEY, "echo", [EchoReq(message="hi")])
        self.assertEqual(32, len(seen["trace_id"]))

    def test_server_span_covers_handler(self):
        seen = {}
        tracer = RecordingTracer()
        srv = _start_server(seen, tracer=tracer)
        self.addCleanup(srv.stop)
        cli = cli_mod.Client(srv.actual_addr())
        self.addCleanup(cli.close)

        cli.call(SERVICE_KEY, "echo", [EchoReq(message="hi")],
                 metadata={"traceId": "trace-from-upstream"})

        self.assertEqual(1, len(tracer.spans))
        span = tracer.spans[0]
        self.assertEqual(SERVICE_KEY + "#echo", span.name)
        self.assertEqual("trace-from-upstream", span.trace_id)
        self.assertEqual(span.span_id, seen["span_id"])
        self.assertIsNone(span.error)

    def test_server_rejected_request_ends_span(self):
        tracer = RecordingTracer()
        srv = srv_mod.Server(("127.0.0.1", 0), tracer=tracer)
        srv.start()
        self.addCleanup(srv.stop)
        cli = cli_mod.Client(srv.actual_addr())
        self.addCleanup(cli.close)

        with self.assertRaises(cli_mod.RpcError):
            cli.call(SERVICE_KEY, "missing", [EchoReq(message="hi")])

        span = tracer.spans[0]
        self.assertEqual(1, span.ended)
        self.assertIsInstance(span.error, tracing.RejectedError)


if __name__ == "__main__":
    unittest.main()
