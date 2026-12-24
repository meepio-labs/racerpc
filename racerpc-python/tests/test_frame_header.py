"""帧头校验测试：v1 接受 NONE/GZIP，SNAPPY 保留但必须拒绝；服务端只接受 PROTOBUF 正文。"""
import os
import socket
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from racerpc import frame, wire
from racerpc import server as srv_mod


SERVICE_KEY = "default/demo.EchoService:1.0.0"


def _read_frame(sock):
    buf = b""
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("connection closed before a full frame arrived")
        buf += chunk
        try:
            return frame.decode(buf)[0]
        except frame.ShortReadError:
            continue


class FrameHeaderTest(unittest.TestCase):
    def test_rejects_unsupported_version(self):
        enc = bytearray(frame.encode(frame.Frame(body=b"hello")))
        enc[4] = frame.VERSION + 1
        with self.assertRaises(frame.UnsupportedHeaderError) as ctx:
            frame.decode(bytes(enc))
        self.assertIn("version", str(ctx.exception))

    def test_rejects_snappy_compression(self):
        enc = bytearray(frame.encode(frame.Frame(body=b"hello")))
        enc[7] = frame.COMPRESS_SNAPPY
        with self.assertRaises(frame.UnsupportedHeaderError) as ctx:
            frame.decode(bytes(enc))
        self.assertIn("SNAPPY", str(ctx.exception))

    def test_accepts_gzip_compression(self):
        body = b"gzip-frame-" * 300
        enc = frame.encode(frame.Frame(body=body), frame.COMPRESS_GZIP)
        self.assertEqual(frame.COMPRESS_GZIP, enc[7])
        decoded, consumed = frame.decode(enc)
        self.assertEqual(len(enc), consumed)
        self.assertEqual(body, decoded.body)
        self.assertEqual(frame.COMPRESS_GZIP, decoded.compress_type)

    def test_accepts_none_compression(self):
        enc = frame.encode(frame.Frame(body=b"hello", compress_type=frame.COMPRESS_NONE))
        decoded, consumed = frame.decode(enc)
        self.assertEqual(len(enc), consumed)
        self.assertEqual(b"hello", decoded.body)

    def test_server_rejects_unsupported_serializer_before_parsing_body(self):
        called = []

        class _Handler(srv_mod.Handler):
            def handle(self, param_types, param_bytes):
                called.append(True)
                raise AssertionError("handler must not run for HESSIAN2")

        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.register(SERVICE_KEY, "echo", _Handler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            sock = socket.create_connection((host, port), timeout=2)
            try:
                sock.sendall(frame.encode(frame.Frame(
                    frame_type=frame.FRAME_REQUEST,
                    serialize_type=frame.SERIALIZE_HESSIAN2,
                    consistency_level=frame.CONSISTENCY_AP,
                    request_id=42,
                    body=b"not-a-protobuf-request")))
                resp = _read_frame(sock)
            finally:
                sock.close()
        finally:
            srv.stop()

        self.assertEqual([], called)
        self.assertEqual(frame.FRAME_RESPONSE, resp.frame_type)
        self.assertEqual(42, resp.request_id)
        parsed = wire.parse_response(resp.body)
        self.assertEqual("SERIALIZE", parsed.error_code)
        self.assertIn("HESSIAN2", parsed.error_message)


if __name__ == "__main__":
    unittest.main()
