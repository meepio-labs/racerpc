"""协议向前兼容：未知帧类型按长度跳过，同一连接上的正常请求/响应不受影响。"""
import os
import socket
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import frame
from racerpc import server as srv_mod
from racerpc import wire

SERVICE_KEY = "default/demo.EchoService:1.0.0"


def read_frame(peer):
    data = bytearray()
    while True:
        try:
            return frame.decode(data)[0]
        except frame.ShortReadError:
            chunk = peer.recv(4096)
            if not chunk:
                raise EOFError()
            data.extend(chunk)


class _Handler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        return EchoResp(message="ok", **{"from": "py-server"})


class UnknownFrameTest(unittest.TestCase):
    def test_client_skips_unknown_frame_type(self):
        with socket.create_server(("127.0.0.1", 0)) as listener:
            listener.settimeout(3)
            client = cli_mod.Client(listener.getsockname())
            self.addCleanup(client.close)
            with listener.accept()[0] as peer, ThreadPoolExecutor(1) as pool:
                peer.settimeout(2)
                pending = pool.submit(client.call, SERVICE_KEY, "echo", [EchoReq(message="hi")])
                req = read_frame(peer)
                self.assertEqual(frame.FRAME_REQUEST, req.frame_type)
                peer.sendall(frame.encode(frame.Frame(frame_type=99, request_id=1, body=b"skip")))
                peer.sendall(frame.encode(frame.Frame(frame_type=frame.FRAME_RESPONSE,
                                                     request_id=req.request_id)))
                self.assertIsNone(pending.result(timeout=2))

    def test_server_skips_unknown_frame_type(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _Handler())
        srv.start()
        self.addCleanup(srv.stop)
        host, port = srv.actual_addr()
        with socket.create_connection((host, port), timeout=3) as conn:
            conn.settimeout(3)
            conn.sendall(frame.encode(frame.Frame(frame_type=99, request_id=1, body=b"skip")))
            body = wire.build_request(SERVICE_KEY, "echo", [EchoReq(message="hi")])
            conn.sendall(frame.encode(frame.Frame(
                frame_type=frame.FRAME_REQUEST, request_id=7, body=body,
                attachments={"serviceKey": SERVICE_KEY, "methodName": "echo"})))
            reply = read_frame(conn)
            self.assertEqual(frame.FRAME_RESPONSE, reply.frame_type)
            self.assertEqual(7, reply.request_id)
            parsed = wire.parse_response(reply.body)
            self.assertFalse(parsed.has_error)
            resp = EchoResp()
            resp.ParseFromString(parsed.value_bytes)
            self.assertEqual("ok", resp.message)


if __name__ == "__main__":
    unittest.main()
