"""结构化日志测试：注入 logger 与生产默认 logger。"""
import contextlib
import io
import json
import os
import sys
import threading
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod
from racerpc.logging import StructuredLogger

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _CaptureLogger:
    """捕获日志记录：records = [(level, msg, fields_dict), ...]。

    对齐设计稿：库内调用 _log(level, msg, **fields)，本类记录后断言。"""

    def __init__(self):
        self.records = []
        self._lock = threading.Lock()

    def log(self, level, msg, **fields):
        with self._lock:
            self.records.append((level, msg, dict(fields)))

    def find(self, msg_substring):
        with self._lock:
            return [r for r in self.records if msg_substring in r[1]]


def _safe_call(c, svc, mth):
    try:
        c.call(svc, mth, [EchoReq()], EchoResp())
    except Exception:
        pass


class ServerLoggingTest(unittest.TestCase):
    def _new_server(self, cap):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_logger(cap)
        return srv

    def test_listening_log(self):
        cap = _CaptureLogger()
        srv = self._new_server(cap)
        srv.start()
        try:
            hits = cap.find("listening")
            self.assertGreaterEqual(len(hits), 1, "no listening log: %r" % cap.records)
            self.assertEqual(hits[0][0], "info")
            self.assertIn("addr", hits[0][2])
        finally:
            srv.shutdown(timeout=2.0)

    def test_reject_draining_log(self):
        cap = _CaptureLogger()
        srv = self._new_server(cap)
        srv.set_max_inflight(16)

        class _H(srv_mod.Handler):
            def handle(self, pt, pb):
                return EchoResp(message="ok")

        srv.register(SERVICE_KEY, "echo", _H())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                # 先完成一次调用，确保连接已建立、读循环已就绪
                _safe_call(c, SERVICE_KEY, "echo")
                # 启动 shutdown（异步摘流），等到确实进入 draining 再发请求，
                # 避免依赖 sleep 的时序竞态
                threading.Thread(target=lambda: srv.shutdown(timeout=2.0),
                                 daemon=True).start()
                deadline = time.time() + 2.0
                while time.time() < deadline and not srv.is_draining():
                    time.sleep(0.005)
                _safe_call(c, SERVICE_KEY, "echo")
                deadline = time.time() + 1.0
                while time.time() < deadline and not cap.find("reject"):
                    time.sleep(0.02)
                hits = cap.find("reject")
                # draining 或 inflight full 至少其一；draining 路径应含 draining 字样
                drain_hits = [r for r in hits if "draining" in r[1]]
                self.assertGreaterEqual(len(drain_hits), 1,
                                        "no reject:draining log: %r" % cap.records)
            finally:
                c.close()
        except Exception:
            srv.shutdown(timeout=2.0)
            raise

    def test_reject_inflight_full_log(self):
        cap = _CaptureLogger()
        srv = self._new_server(cap)
        srv.set_max_inflight(1)
        gate = threading.Event()

        class _Gated(srv_mod.Handler):
            def handle(self, pt, pb):
                gate.wait(5)
                return EchoResp(message="ok")

        srv.register(SERVICE_KEY, "echo", _Gated())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                # 发 3 个请求：1 个占满 inflight，另 2 个应触发 inflight full
                errs = []
                def _call():
                    try:
                        c.call(SERVICE_KEY, "echo", [EchoReq()], EchoResp())
                    except Exception as e:
                        errs.append(e)
                ts = [threading.Thread(target=_call, daemon=True) for _ in range(3)]
                for t in ts:
                    t.start()
                time.sleep(0.3)
                gate.set()
                for t in ts:
                    t.join(5)
                deadline = time.time() + 1.0
                while time.time() < deadline and not cap.find("inflight full"):
                    time.sleep(0.02)
                hits = cap.find("inflight full")
                self.assertGreaterEqual(len(hits), 1,
                                        "no reject:inflight full log: %r" % cap.records)
                self.assertEqual(hits[0][0], "warn")
                self.assertIn("inflight", hits[0][2])
            finally:
                c.close()
        finally:
            srv.shutdown(timeout=2.0)

    def test_handler_panic_log(self):
        cap = _CaptureLogger()
        srv = self._new_server(cap)
        srv.set_max_inflight(16)

        class _Panic(srv_mod.Handler):
            def handle(self, pt, pb):
                raise RuntimeError("boom")

        srv.register(SERVICE_KEY, "echo", _Panic())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                _safe_call(c, SERVICE_KEY, "echo")
                deadline = time.time() + 1.0
                while time.time() < deadline and not cap.find("handler panic"):
                    time.sleep(0.02)
                hits = cap.find("handler panic")
                self.assertGreaterEqual(len(hits), 1,
                                        "no handler panic log: %r" % cap.records)
                self.assertEqual(hits[0][0], "warn")
            finally:
                c.close()
        finally:
            srv.shutdown(timeout=2.0)

    def test_handler_timeout_log(self):
        cap = _CaptureLogger()
        srv = self._new_server(cap)
        srv.set_max_inflight(16)
        srv.set_handler_timeout(0.2)

        class _Stuck(srv_mod.Handler):
            def handle(self, pt, pb):
                time.sleep(1.0)
                return EchoResp(message="late")

        srv.register(SERVICE_KEY, "echo", _Stuck())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port))
            try:
                _safe_call(c, SERVICE_KEY, "echo")
                deadline = time.time() + 1.0
                while time.time() < deadline and not cap.find("handler timeout"):
                    time.sleep(0.02)
                hits = cap.find("handler timeout")
                self.assertGreaterEqual(len(hits), 1,
                                        "no handler timeout log: %r" % cap.records)
                self.assertEqual(hits[0][0], "warn")
            finally:
                c.close()
        finally:
            srv.shutdown(timeout=2.0)

    def test_shutdown_logs(self):
        cap = _CaptureLogger()
        srv = self._new_server(cap)
        srv.start()
        time.sleep(0.1)
        srv.shutdown(timeout=2.0)
        self.assertGreaterEqual(len(cap.find("draining")), 1,
                                "no draining started log: %r" % cap.records)
        self.assertGreaterEqual(len(cap.find("shutdown: done")),
                                1, "no shutdown:done log: %r" % cap.records)


class ClientLoggingTest(unittest.TestCase):
    def test_dial_failed_log(self):
        cap = _CaptureLogger()
        # 连不存在的端口（127.0.0.1:1 通常拒绝）
        try:
            cli_mod.Client(("127.0.0.1", 1), dial_timeout=0.3, logger=cap)
        except Exception:
            pass
        hits = cap.find("dial failed")
        self.assertGreaterEqual(len(hits), 1,
                                "no dial failed log: %r" % cap.records)
        self.assertEqual(hits[0][0], "warn")

    def test_connected_log(self):
        cap = _CaptureLogger()
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.start()
        try:
            host, port = srv.actual_addr()
            try:
                c = cli_mod.Client((host, port), logger=cap)
                try:
                    hits = cap.find("connected")
                    self.assertGreaterEqual(len(hits), 1,
                                            "no connected log: %r" % cap.records)
                    self.assertEqual(hits[0][0], "info")
                finally:
                    c.close()
            finally:
                pass
        finally:
            srv.shutdown(timeout=2.0)


class DefaultLoggerTest(unittest.TestCase):
    def test_default_threshold_filters_info_and_emits_warning(self):
        output = io.StringIO()
        logger = StructuredLogger(level="warn", stream=output)
        logger.log("info", "rpc connected", addr="127.0.0.1:18888")
        logger.log("warn", "rpc dial failed", addr="127.0.0.1:1", err="refused")

        lines = [line for line in output.getvalue().splitlines() if line]
        self.assertEqual(len(lines), 1, output.getvalue())
        record = json.loads(lines[0])
        self.assertEqual(record["level"], "warn")
        self.assertEqual(record["msg"], "rpc dial failed")
        self.assertEqual(record["err"], "refused")

    def test_off_disables_default_logger(self):
        output = io.StringIO()
        StructuredLogger(level="off", stream=output).log("error", "hidden")
        self.assertEqual("", output.getvalue())

    def test_client_uses_visible_default_logger(self):
        output = io.StringIO()
        with mock.patch.dict(os.environ, {"RACERPC_LOG_LEVEL": "warn"}, clear=False):
            with contextlib.redirect_stderr(output):
                try:
                    cli_mod.Client(("127.0.0.1", 1), dial_timeout=0.2)
                except Exception:
                    pass
        records = [json.loads(line) for line in output.getvalue().splitlines() if line]
        self.assertTrue(any(record.get("msg") == "rpc dial failed" for record in records),
                        output.getvalue())


if __name__ == "__main__":
    unittest.main()
