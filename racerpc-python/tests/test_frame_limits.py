"""帧长度上限测试：头部声明的 body/attach 超限必须立刻判为协议错误。

与 Java ProtocolConstants（10MiB / 64KiB）保持一致，防止对端用超大长度字段
把服务端读缓冲撑到内存耗尽。
"""
import os
import socket
import struct
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from racerpc import frame
from racerpc import server as srv_mod


def _header(body_len=0, attach_len=0):
    return struct.pack(
        ">IBBBBBBIqiII",
        frame.MAGIC, frame.VERSION, frame.FRAME_REQUEST, frame.SERIALIZE_PROTOBUF,
        0, frame.CONSISTENCY_AP, 0, 0, 1, 0, body_len, attach_len)


class FrameLimitTest(unittest.TestCase):
    def test_reject_body_over_limit(self):
        with self.assertRaises(frame.FrameTooLargeError) as ctx:
            frame.decode(_header(body_len=frame.MAX_BODY_LENGTH + 1))
        self.assertIn("bodyLength", str(ctx.exception))

    def test_reject_attachments_over_limit(self):
        with self.assertRaises(frame.FrameTooLargeError) as ctx:
            frame.decode(_header(attach_len=frame.MAX_ATTACH_LENGTH + 1))
        self.assertIn("attachLength", str(ctx.exception))

    def test_accept_body_at_limit(self):
        enc = frame.encode(frame.Frame(body=b"x" * frame.MAX_BODY_LENGTH))
        decoded, consumed = frame.decode(enc)
        self.assertEqual(len(enc), consumed)
        self.assertEqual(frame.MAX_BODY_LENGTH, len(decoded.body))

    def test_decode_accepts_bytearray(self):
        enc = frame.encode(frame.Frame(body=b"hello"))
        decoded, consumed = frame.decode(bytearray(enc))
        self.assertEqual(len(enc), consumed)
        self.assertEqual(b"hello", decoded.body)

    def test_server_closes_connection_on_oversized_header(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.start()
        _, port = srv.actual_addr()
        sock = socket.create_connection(("127.0.0.1", port), timeout=2)
        try:
            sock.sendall(_header(body_len=frame.MAX_BODY_LENGTH + 1))
            # 服务端读到超限头部后必须主动断开，而不是继续等 payload
            deadline = time.monotonic() + 2
            closed = False
            while time.monotonic() < deadline:
                try:
                    sock.settimeout(0.2)
                    if not sock.recv(1024):
                        closed = True
                        break
                except socket.timeout:
                    continue
                except OSError:
                    closed = True
                    break
            self.assertTrue(closed, "server should close connection on oversized frame header")
        finally:
            sock.close()
            srv.stop()


if __name__ == "__main__":
    unittest.main()
