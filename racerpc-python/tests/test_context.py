"""跨语言调用上下文（traceId/spanId/grayTag/tenantId + metadata）透传。"""
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import context as ctx_mod
from racerpc import server as srv_mod

SERVICE_KEY = "default/demo.ContextService:1.0.0"


class _ContextEchoHandler(srv_mod.Handler):
    """记录 handler 收到的 CallContext，并顺带验证 current() 可读。"""

    def __init__(self):
        self.seen = None
        self.current_seen = None

    def handle_with_context(self, ctx, param_types, param_bytes):
        self.seen = ctx
        self.current_seen = ctx_mod.current()
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-server"})


class _ContextStreamHandler(srv_mod.StreamHandler):
    def __init__(self):
        self.seen = None

    def handle_with_context(self, ctx, param_types, param_bytes, sender):
        self.seen = ctx
        sender.send(EchoResp(message="s-1", **{"from": "py-stream"}))
        sender.close()


class _ContextBidiHandler(srv_mod.BidiStreamHandler):
    def __init__(self):
        self.seen = None

    def new_client_message(self):
        return EchoReq()

    def handle_with_context(self, ctx, recv, sender):
        self.seen = ctx
        msg = recv.recv(timeout=3)
        sender.send(EchoResp(message=msg.message + "-echo", **{"from": "py-bidi"}))
        sender.close()


def _start_server(testcase, handler=None, stream_handler=None, bidi_handler=None,
                  authenticator=None):
    srv = srv_mod.Server(("127.0.0.1", 0))
    if handler is not None:
        srv.register(SERVICE_KEY, "echo", handler)
    if stream_handler is not None:
        srv.register_stream(SERVICE_KEY, "stream", stream_handler)
    if bidi_handler is not None:
        srv.register_bidi_stream(SERVICE_KEY, "bidi", bidi_handler)
    if authenticator is not None:
        srv.set_authenticator(authenticator)
    srv.start()
    testcase.addCleanup(srv.stop)
    return srv


def _client(srv, metadata=None):
    host, port = srv.actual_addr()
    return cli_mod.Client((host, port), metadata=metadata)


class CallContextTest(unittest.TestCase):
    def test_unary_context_reaches_handler(self):
        handler = _ContextEchoHandler()
        srv = _start_server(self, handler=handler)
        c = _client(srv)
        self.addCleanup(c.close)

        metadata = {"traceId": "trace-1", "spanId": "span-1",
                    "grayTag": "gray-a", "tenantId": "tenant-9",
                    "bizChannel": "app"}
        out = c.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp(),
                     metadata=metadata)
        self.assertEqual(out.message, "hi")
        self.assertEqual(handler.seen.trace_id, "trace-1")
        self.assertEqual(handler.seen.span_id, "span-1")
        self.assertEqual(handler.seen.gray_tag, "gray-a")
        self.assertEqual(handler.seen.tenant_id, "tenant-9")
        self.assertEqual(handler.seen.metadata["bizChannel"], "app")
        self.assertEqual(handler.seen.service_key, SERVICE_KEY)
        self.assertEqual(handler.seen.method_name, "echo")
        self.assertIs(handler.current_seen, handler.seen)

    def test_authenticated_principal_overrides_claimed_caller(self):
        handler = _ContextEchoHandler()

        def authenticate(req):
            if req["token"] == "token-a":
                return "alice"
            raise ValueError("invalid authToken")

        srv = _start_server(self, handler=handler, authenticator=authenticate)
        c = _client(srv, metadata={"authToken": "token-a", "caller": "mallory"})
        self.addCleanup(c.close)

        c.call(SERVICE_KEY, "echo", [EchoReq(message="hi")], EchoResp())
        self.assertEqual(handler.seen.caller, "alice")

    def test_stream_context_reaches_handler(self):
        handler = _ContextStreamHandler()
        srv = _start_server(self, stream_handler=handler)
        c = _client(srv)
        self.addCleanup(c.close)

        # Python 消费端目前用 BidiStream 句柄读 server-streaming 帧
        bs = c.invoke_bidi_stream(SERVICE_KEY, "stream", [], EchoResp,
                                  metadata={"traceId": "stream-trace"})
        self.assertEqual(bs.recv(timeout=3).message, "s-1")
        self.assertIsNone(bs.recv(timeout=3))
        bs.close()
        self.assertEqual(handler.seen.trace_id, "stream-trace")

    def test_bidi_context_reaches_handler(self):
        handler = _ContextBidiHandler()
        srv = _start_server(self, bidi_handler=handler)
        c = _client(srv)
        self.addCleanup(c.close)

        bs = c.invoke_bidi_stream(SERVICE_KEY, "bidi", [], EchoResp,
                                  metadata={"tenantId": "tenant-bidi",
                                            "grayTag": "gray-b"})
        bs.send(EchoReq(message="m1"))
        resp = bs.recv(timeout=3)
        self.assertEqual(resp.message, "m1-echo")
        bs.close()
        self.assertEqual(handler.seen.tenant_id, "tenant-bidi")
        self.assertEqual(handler.seen.gray_tag, "gray-b")


class CallContextUnitTest(unittest.TestCase):
    def test_roundtrip_attachments(self):
        original = ctx_mod.CallContext(trace_id="t", span_id="s", gray_tag="g",
                                       tenant_id="n", metadata={"k": "v"})
        restored = ctx_mod.CallContext.from_attachments(original.attachments())
        self.assertEqual(restored.trace_id, "t")
        self.assertEqual(restored.span_id, "s")
        self.assertEqual(restored.gray_tag, "g")
        self.assertEqual(restored.tenant_id, "n")
        self.assertEqual(restored.metadata, {"k": "v"})

    def test_empty_fields_are_not_written(self):
        self.assertEqual(ctx_mod.CallContext().attachments(), {})

    def test_use_binds_and_restores(self):
        ctx = ctx_mod.CallContext(trace_id="t1")
        self.assertIsNone(ctx_mod.current())
        with ctx_mod.use(ctx):
            self.assertIs(ctx_mod.current(), ctx)
        self.assertIsNone(ctx_mod.current())

    def test_copied_context_survives_worker_thread(self):
        ctx = ctx_mod.CallContext(trace_id="t2")
        seen = {}

        with ctx_mod.use(ctx):
            copied = ctx_mod.copy_context()

        def worker():
            ctx_mod.run_in(copied, lambda: seen.setdefault("trace", ctx_mod.current().trace_id))

        t = threading.Thread(target=worker)
        t.start()
        t.join(timeout=3)
        self.assertEqual(seen["trace"], "t2")


if __name__ == "__main__":
    unittest.main()
