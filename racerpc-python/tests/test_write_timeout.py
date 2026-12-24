"""服务端写超时：慢客户端不读时写线程必须尽快失败并断开连接。"""
import os
import socket
import struct
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import frame, wire
from racerpc import server as srv_mod

SERVICE_KEY = "default/demo.EchoService:1.0.0"


class _BigStreamHandler(srv_mod.StreamHandler):
    """持续推送大消息，直到写超时打断连接。"""

    def __init__(self, observed):
        self._observed = observed

    def handle(self, param_types, param_bytes, sender):
        start = time.time()
        payload = "x" * (512 * 1024)
        try:
            for _ in range(64):
                sender.send(EchoResp(message=payload, **{"from": "big"}))
        except srv_mod.StreamClosedError as e:
            self._observed.append((e, time.time() - start))


class _BigUnaryHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        return EchoResp(message="y" * (4 * 1024 * 1024), **{"from": "big-unary"})


class _EchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        return EchoResp(message="echo", **{"from": "echo"})


def _recv_exact(sock, size):
    buf = b""
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise AssertionError("connection closed while reading frame")
        buf += chunk
    return buf


def _read_frame(sock):
    header = _recv_exact(sock, frame.HEADER_LENGTH)
    fields = struct.unpack_from(">IBBBBBBIqiII", header, 0)
    body_len, attach_len = fields[10], fields[11]
    payload = _recv_exact(sock, body_len + attach_len)
    decoded, _ = frame.decode(header + payload)
    return decoded


def _stalled_client(addr, payload):
    """连上后只发请求、不读响应的客户端，模拟写阻塞的慢消费者。"""
    sock = socket.create_connection(addr, timeout=5)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.sendall(payload)
    return sock


class WriteTimeoutTest(unittest.TestCase):
    def test_default_and_disable(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        self.assertEqual(srv._write_timeout, srv_mod.Server.DEFAULT_WRITE_TIMEOUT)
        srv.set_write_timeout(0.5)
        self.assertEqual(srv._write_timeout, 0.5)
        srv.set_write_timeout(0)
        self.assertEqual(srv._write_timeout, 0.0)

    def test_server_stream_write_times_out_and_aborts_connection(self):
        observed = []
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_write_timeout(0.2)
        srv.register_stream(SERVICE_KEY, "big", _BigStreamHandler(observed))
        srv.start()
        try:
            open_frame = frame.Frame(
                frame_type=frame.FRAME_STREAM_OPEN, stream_id=1, request_id=1,
                body=wire.build_request(SERVICE_KEY, "big", []))
            sock = _stalled_client(srv.actual_addr(), frame.encode(open_frame))
            try:
                deadline = time.time() + 8
                while not observed and time.time() < deadline:
                    time.sleep(0.02)
                self.assertTrue(observed, "handler did not observe the write timeout")
                err, elapsed = observed[0]
                self.assertIn("write timeout", str(err))
                self.assertLess(elapsed, 6.0)
                self.assertEqual(self._wait_active_conns(srv, 0), 0)
            finally:
                sock.close()
        finally:
            srv.stop()

    def test_unary_response_write_failure_closes_connection(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_write_timeout(0.2)
        srv.register(SERVICE_KEY, "bigUnary", _BigUnaryHandler())
        srv.start()
        try:
            request = frame.Frame(
                frame_type=frame.FRAME_REQUEST, request_id=7,
                body=wire.build_request(SERVICE_KEY, "bigUnary", []))
            sock = _stalled_client(srv.actual_addr(), frame.encode(request))
            try:
                self.assertEqual(self._wait_active_conns(srv, 0), 0)
            finally:
                sock.close()
        finally:
            srv.stop()

    def test_idle_connection_survives_read_timeout(self):
        srv = srv_mod.Server(("127.0.0.1", 0))
        srv.set_write_timeout(0.2)
        srv.register(SERVICE_KEY, "echo", _EchoHandler())
        srv.start()
        try:
            sock = socket.create_connection(srv.actual_addr(), timeout=5)
            try:
                ping = frame.Frame(frame_type=frame.FRAME_HEARTBEAT_PING, request_id=11)
                sock.sendall(frame.encode(ping))
                self.assertEqual(_read_frame(sock).frame_type, frame.FRAME_HEARTBEAT_PONG)
                # 空闲时长超过写超时数倍：recv 超时只应继续等待，不能关连接。
                time.sleep(0.8)
                ping = frame.Frame(frame_type=frame.FRAME_HEARTBEAT_PING, request_id=12)
                sock.sendall(frame.encode(ping))
                self.assertEqual(_read_frame(sock).request_id, 12)
            finally:
                sock.close()
            self.assertEqual(self._wait_active_conns(srv, 0), 0)
        finally:
            srv.stop()

    @staticmethod
    def _wait_active_conns(srv, expected, timeout=8.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if srv._active_connections == expected:
                return expected
            time.sleep(0.02)
        return srv._active_connections


if __name__ == "__main__":
    unittest.main()
