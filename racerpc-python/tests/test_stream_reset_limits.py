"""STREAM_RST 附件超限兜底测试。"""
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from racerpc import frame
from racerpc import server as srv_mod


class _CaptureConn:
    def __init__(self):
        self.data = bytearray()

    def sendall(self, payload):
        self.data.extend(payload)


def _sender():
    conn = _CaptureConn()
    sender = srv_mod.StreamSender(conn, 7, 9, frame.CONSISTENCY_AP, threading.Lock())
    return sender, conn


def _last_frame(conn):
    decoded, consumed = frame.decode(bytes(conn.data))
    return decoded, consumed


class StreamResetLimitTest(unittest.TestCase):
    def test_oversized_error_message_falls_back(self):
        sender, conn = _sender()
        sender.error("x" * (frame.MAX_ATTACH_LENGTH + 1))
        decoded, _ = _last_frame(conn)
        self.assertEqual(decoded.frame_type, frame.FRAME_STREAM_RST)
        self.assertEqual(decoded.attachments["error"], frame.RST_MESSAGE_TOO_LONG)
        self.assertEqual(decoded.attachments["errorCode"], "UNKNOWN")

    def test_prefixed_code_is_preserved(self):
        sender, conn = _sender()
        sender.error("LIMIT: server busy")
        decoded, _ = _last_frame(conn)
        self.assertEqual(decoded.attachments["errorCode"], "LIMIT")
        # error 保留完整文案，兼容只读取 error 的旧客户端。
        self.assertEqual(decoded.attachments["error"], "LIMIT: server busy")

    def test_frame_too_large_maps_to_serialize(self):
        sender, conn = _sender()
        sender.error(frame.FrameTooLargeError(
            "bodyLength %d exceeds limit %d" % (frame.MAX_BODY_LENGTH + 1, frame.MAX_BODY_LENGTH)))
        decoded, _ = _last_frame(conn)
        self.assertEqual(decoded.attachments["errorCode"], "SERIALIZE")


if __name__ == "__main__":
    unittest.main()
