"""RACE v1 正文 gzip：跨语言样本、阈值回退、防解压炸弹与端到端互通。"""
import gzip
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import frame
from racerpc import server as srv_mod


SERVICE_KEY = "default/demo.EchoService:1.0.0"
FIXTURE_PLAIN = "RACE-gzip-fixture:" * 16
FIXTURE_HEX = (
    "1f8b08000000000002ff0b727476d54dafca2cd04dcbac28292d4ab50a1a1541120100b00b76a420010000"
)


class _Handler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-gzip-server"})


class _Collector:
    """记录写出的字节，用来在 wire 层断言压缩标记。"""

    def __init__(self):
        self.frames = []

    def sendall(self, data):
        self.frames.append(data)


class FrameCompressionTest(unittest.TestCase):
    def test_decodes_cross_language_fixture(self):
        payload = bytes.fromhex(FIXTURE_HEX)
        header = frame.encode(frame.Frame(body=b"x"))[:frame.HEADER_LENGTH]
        header = bytearray(header)
        header[7] = frame.COMPRESS_GZIP
        header[26:30] = len(payload).to_bytes(4, "big")
        decoded, consumed = frame.decode(bytes(header) + payload)
        self.assertEqual(frame.HEADER_LENGTH + len(payload), consumed)
        self.assertEqual(FIXTURE_PLAIN.encode("utf-8"), decoded.body)

    def test_round_trip_compresses_wire_body(self):
        body = b"compress-me-" * 600
        encoded = frame.encode(frame.Frame(body=body), frame.COMPRESS_GZIP, 1)
        self.assertEqual(frame.COMPRESS_GZIP, encoded[7])
        self.assertLess(int.from_bytes(encoded[26:30], "big"), len(body))
        decoded, _ = frame.decode(encoded)
        self.assertEqual(body, decoded.body)
        self.assertEqual(frame.COMPRESS_GZIP, decoded.compress_type)

    def test_small_body_stays_plain(self):
        encoded = frame.encode(frame.Frame(body=b"tiny"), frame.COMPRESS_GZIP)
        self.assertEqual(frame.COMPRESS_NONE, encoded[7])
        self.assertEqual(b"tiny", frame.decode(encoded)[0].body)

    def test_zero_threshold_allows_small_compressible_body(self):
        encoded = frame.encode(frame.Frame(body=b"a" * 64), frame.COMPRESS_GZIP, 0)
        self.assertEqual(frame.COMPRESS_GZIP, encoded[7])

    def test_incompressible_body_falls_back_to_plain(self):
        body = os.urandom(512)
        encoded = frame.encode(frame.Frame(body=body), frame.COMPRESS_GZIP, 1)
        self.assertEqual(frame.COMPRESS_NONE, encoded[7])
        self.assertEqual(body, frame.decode(encoded)[0].body)

    def test_negative_threshold_uses_default(self):
        encoded = frame.encode(frame.Frame(body=b"tiny"), frame.COMPRESS_GZIP, -1)
        self.assertEqual(frame.COMPRESS_NONE, encoded[7])

    def test_decompression_bomb_is_bounded(self):
        payload = gzip.compress(b"\0" * (1024 * 1024), mtime=0)
        with self.assertRaises(frame.FrameTooLargeError):
            frame._gunzip_limited(payload, 4096)

    def test_empty_gzip_body_is_rejected(self):
        with self.assertRaises(frame.CompressionError):
            frame._gunzip_limited(b"", frame.MAX_BODY_LENGTH)

    def test_snappy_is_rejected(self):
        with self.assertRaises(frame.UnsupportedHeaderError):
            frame.encode(frame.Frame(body=b"x", compress_type=frame.COMPRESS_SNAPPY))

    def test_stream_sender_writes_gzip_frames(self):
        srv = srv_mod.Server(("127.0.0.1", 0), compress_type=frame.COMPRESS_GZIP,
                             compress_min_bytes=1)
        collector = _Collector()
        sender = srv_mod.StreamSender(collector, 7, 9, frame.CONSISTENCY_AP,
                                      threading.Lock(), encode_fn=srv._encode)
        sender.send(EchoResp(message="gzip-stream-" * 200))
        self.assertEqual(1, len(collector.frames))
        decoded, _ = frame.decode(collector.frames[0])
        self.assertEqual(frame.FRAME_STREAM_DATA, decoded.frame_type)
        self.assertEqual(frame.COMPRESS_GZIP, decoded.compress_type)
        self.assertEqual("gzip-stream-" * 200, EchoResp.FromString(decoded.body).message)

    def test_python_gzip_self_loop(self):
        srv = srv_mod.Server(("127.0.0.1", 0), compress_type=frame.COMPRESS_GZIP,
                             compress_min_bytes=1)
        srv.register(SERVICE_KEY, "echo", _Handler())
        srv.start()
        try:
            host, port = srv.actual_addr()
            cli = cli_mod.Client((host, port), compress_type=frame.COMPRESS_GZIP,
                                 compress_min_bytes=1)
            try:
                message = "gzip-python-" * 400
                resp = cli.call(SERVICE_KEY, "echo", [EchoReq(message=message)], EchoResp())
                self.assertEqual(message, resp.message)
                self.assertEqual("py-gzip-server", getattr(resp, "from"))
            finally:
                cli.close()
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main()
