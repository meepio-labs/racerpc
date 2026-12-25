"""流式链路追踪：一条流一个 Span、数据帧计数与取消/拒绝语义。"""
import os
import sys
import threading
import time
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
        self.tags = {}
        self.error = None
        self.ended = 0
        self._lock = threading.Lock()

    def tag(self, key, value):
        self.tags[key] = value

    def end(self, error=None):
        with self._lock:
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

    def by_role(self, role):
        with self._lock:
            spans = list(self.spans)
        return [s for s in spans if s.tags.get("streamRole") == role]


def _wait_ended(span, timeout=3.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if span.ended:
            return True
        time.sleep(0.01)
    return span.ended > 0


def _wait_role(tracer, role, timeout=3.0):
    """等某个角色的 span 出现。

    Provider 的 span 由服务端线程收到 STREAM_OPEN 后才创建，客户端 close() 返回时
    服务端可能还没处理到这一帧，直接取 by_role(...)[0] 会偶发 IndexError。
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        spans = tracer.by_role(role)
        if spans:
            return spans[0]
        time.sleep(0.01)
    raise AssertionError("no %s span recorded in %.1fs" % (role, timeout))


class _BidiEchoHandler(srv_mod.BidiStreamHandler):
    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        while True:
            msg = recv.recv()
            if msg is None:
                break
            sender.send(EchoResp(message=msg.message, **{"from": "bidi-echo"}))


class _HoldBidiHandler(srv_mod.BidiStreamHandler):
    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        try:
            while True:
                if recv.recv(timeout=5) is None:
                    break
        finally:
            sender.close()


class _ServerStreamHandler(srv_mod.StreamHandler):
    def handle(self, param_types, param_bytes, sender):
        for m in ("s1", "s2", "s3"):
            sender.send(EchoResp(message=m, **{"from": "server-stream"}))


class StreamTracingTest(unittest.TestCase):
    def _start(self, register, tracer=None):
        srv = srv_mod.Server(("127.0.0.1", 0), tracer=tracer)
        register(srv)
        srv.start()
        self.addCleanup(srv.stop)
        return srv

    def test_bidi_stream_records_one_span_per_side(self):
        tracer = RecordingTracer()
        srv = self._start(lambda s: s.register_bidi_stream(
            SERVICE_KEY, "bidiEcho", _BidiEchoHandler()), tracer=tracer)
        cli = cli_mod.Client(srv.actual_addr(), tracer=tracer)
        self.addCleanup(cli.close)

        bs = cli.invoke_bidi_stream(SERVICE_KEY, "bidiEcho", [],
                                    lambda: EchoResp(), timeout_millis=5000)
        for m in ("m1", "m2", "m3"):
            bs.send(EchoReq(message=m))
            self.assertEqual(m, bs.recv(timeout=2).message)
        bs.close_send()
        self.assertIsNone(bs.recv(timeout=2))

        self.assertEqual(2, len(tracer.spans))
        consumer = _wait_role(tracer, "consumer")
        provider = _wait_role(tracer, "provider")
        for span in (consumer, provider):
            self.assertEqual(SERVICE_KEY + "#bidiEcho", span.name)
            self.assertTrue(_wait_ended(span), "stream span not ended")
            self.assertEqual(1, span.ended, "stream span ended more than once")
            self.assertIsNone(span.error)
            self.assertEqual("true", span.tags.get("stream"))
            self.assertEqual("3", span.tags.get("streamDataFrames"))
            self.assertEqual(SERVICE_KEY, span.tags.get("serviceKey"))
            self.assertEqual("bidiEcho", span.tags.get("method"))
        # traceId/spanId 跨端一致，Provider 沿用客户端 STREAM_OPEN 写入的值。
        self.assertEqual(consumer.trace_id, provider.trace_id)
        self.assertEqual(consumer.span_id, provider.span_id)

    def test_server_stream_records_sent_frames(self):
        tracer = RecordingTracer()
        srv = self._start(lambda s: s.register_stream(
            SERVICE_KEY, "ss", _ServerStreamHandler()), tracer=tracer)
        cli = cli_mod.Client(srv.actual_addr(), tracer=tracer)
        self.addCleanup(cli.close)

        bs = cli.invoke_bidi_stream(SERVICE_KEY, "ss", [EchoReq(message="go")],
                                    lambda: EchoResp(), timeout_millis=5000)
        got = []
        while True:
            r = bs.recv(timeout=2)
            if r is None:
                break
            got.append(r.message)
        self.assertEqual(["s1", "s2", "s3"], got)

        provider = _wait_role(tracer, "provider")
        consumer = _wait_role(tracer, "consumer")
        self.assertTrue(_wait_ended(provider))
        self.assertTrue(_wait_ended(consumer))
        self.assertEqual("3", provider.tags.get("streamDataFrames"))
        self.assertEqual("3", consumer.tags.get("streamDataFrames"))
        self.assertIsNone(provider.error)

    def test_client_reset_ends_spans_once(self):
        tracer = RecordingTracer()
        srv = self._start(lambda s: s.register_bidi_stream(
            SERVICE_KEY, "hold", _HoldBidiHandler()), tracer=tracer)
        cli = cli_mod.Client(srv.actual_addr(), tracer=tracer)
        self.addCleanup(cli.close)

        bs = cli.invoke_bidi_stream(SERVICE_KEY, "hold", [],
                                    lambda: EchoResp(), timeout_millis=5000)
        bs.close()

        consumer = _wait_role(tracer, "consumer")
        provider = _wait_role(tracer, "provider")
        self.assertTrue(_wait_ended(consumer))
        self.assertTrue(_wait_ended(provider))
        self.assertEqual(1, consumer.ended)
        self.assertEqual(1, provider.ended)
        self.assertIsNotNone(consumer.error)
        self.assertIsNotNone(provider.error, "provider should observe client reset")

    def test_provider_rejection_records_short_span(self):
        tracer = RecordingTracer()
        srv = self._start(lambda s: None, tracer=tracer)
        cli = cli_mod.Client(srv.actual_addr(), tracer=tracer)
        self.addCleanup(cli.close)

        bs = cli.invoke_bidi_stream(SERVICE_KEY, "missing", [],
                                    lambda: EchoResp(), timeout_millis=5000)
        with self.assertRaises(cli_mod.RpcError):
            bs.recv(timeout=2)

        provider = _wait_role(tracer, "provider")
        self.assertEqual(SERVICE_KEY + "#missing", provider.name)
        self.assertTrue(_wait_ended(provider))
        self.assertEqual(1, provider.ended)
        self.assertIsInstance(provider.error, tracing.RejectedError)
        self.assertEqual("true", provider.tags.get("stream"))
        self.assertEqual("0", provider.tags.get("streamDataFrames"))

    def test_tracer_errors_do_not_break_streams(self):
        class BrokenTracer:
            def start_span(self, name, trace_id, span_id):
                raise RuntimeError("tracer down")

        srv = self._start(lambda s: s.register_bidi_stream(
            SERVICE_KEY, "bidiEcho", _BidiEchoHandler()), tracer=BrokenTracer())
        cli = cli_mod.Client(srv.actual_addr(), tracer=BrokenTracer())
        self.addCleanup(cli.close)

        bs = cli.invoke_bidi_stream(SERVICE_KEY, "bidiEcho", [],
                                    lambda: EchoResp(), timeout_millis=5000)
        bs.send(EchoReq(message="still-works"))
        self.assertEqual("still-works", bs.recv(timeout=2).message)
        bs.close_send()
        self.assertIsNone(bs.recv(timeout=2))


if __name__ == "__main__":
    unittest.main()
