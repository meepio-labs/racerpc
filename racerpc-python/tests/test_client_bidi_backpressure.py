"""Python Consumer 双向流入站队列上限测试。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _UnaryEchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-server"})


class _FloodBidiHandler(srv_mod.BidiStreamHandler):
    def new_client_message(self):
        return EchoReq()

    def handle(self, recv, sender):
        try:
            for i in range(64):
                sender.send(EchoResp(message="m%d" % i, **{"from": "flood"}))
        except srv_mod.StreamClosedError:
            pass


class ClientBidiBackpressureTest(unittest.TestCase):
    def test_overflow_resets_only_the_stream(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _UnaryEchoHandler())
        srv.register_bidi_stream(SERVICE_KEY, "flood", _FloodBidiHandler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            c = cli_mod.Client((host, port), stream_recv_queue=2)
            try:
                bs = c.invoke_bidi_stream(
                    SERVICE_KEY, "flood", [], lambda: EchoResp(),
                    timeout_millis=10000)
                # 不消费推送，先让 Provider 填满两条队列并触发第三条溢出。
                self.assertTrue(bs._state.done.wait(5), "stream did not finish")

                error = None
                for _ in range(4):
                    try:
                        item = bs.recv(timeout=2)
                    except cli_mod.RpcError as exc:
                        error = exc
                        break
                    self.assertIsNotNone(item)
                self.assertIsNotNone(error)
                self.assertEqual("LIMIT", error.code)
                self.assertIn("bidi receive queue full", str(error))

                resp = c.call(SERVICE_KEY, "echo", [EchoReq(message="still-ok")],
                              EchoResp())
                self.assertEqual("still-ok", resp.message)
            finally:
                c.close()
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main()
