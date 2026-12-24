"""Unary + streaming RPC 客户端，与 Java native / Go / Node 互通。"""
import math
import selectors
import socket
import time
import threading
import struct

from racerpc import frame, wire, metrics, tracing
from racerpc.logging import default_logger


class RpcError(Exception):
    def __init__(self, code, message):
        super().__init__(f"rpc error: {code}: {message}")
        self.code = code


class _StreamEOF(Exception):
    """流正常结束（收到 STREAM_CLOSE）。"""


class _StreamTrace:
    """一条流会话的 Span 生命周期。

    STREAM_OPEN 时创建，收到 STREAM_CLOSE/STREAM_RST、超时、取消或连接断开时
    一次性结束。流式调用按"一条流一个 Span"采集，STREAM_DATA 只累加计数，
    避免每帧都触发追踪后端上报。end 可能被读线程、看门狗和业务线程并发触发，
    加锁保证只生效一次。
    """

    def __init__(self, span, role, service_key, method_name):
        self._span = span
        self._role = role
        self._lock = threading.Lock()
        self._data_frames = 0
        self._ended = False
        tracing.tag_span(span, "serviceKey", service_key)
        tracing.tag_span(span, "method", method_name)
        tracing.tag_span(span, "streamRole", role)

    def on_data_frame(self):
        """记录一个 STREAM_DATA 帧；不触发追踪后端 IO。"""
        if self._span is None:
            return
        with self._lock:
            self._data_frames += 1

    def end(self, error=None):
        with self._lock:
            if self._ended:
                return
            self._ended = True
            span = self._span
            frames = self._data_frames
        if span is None:
            return
        tracing.tag_span(span, "stream", "true")
        tracing.tag_span(span, "streamDataFrames", str(frames))
        try:
            span.end(error)
        except Exception:
            # 追踪实现异常不能影响流的终态与业务回调。
            pass


class _StreamState:
    """readLoop 与 BidiStream 之间的桥接。bidi 模式走 queue，不走回调。"""

    def __init__(self, new_msg, recv_queue_size, recv_buffer_bytes=0, trace=None):
        self.new_msg = new_msg
        self.done = threading.Event()
        self._once = threading.Lock()
        self._closed = False
        self.recv_q = _BidiQueue(recv_queue_size, recv_buffer_bytes)
        self.recv_err = None  # 异常结束时的 error
        self.trace = trace

    def finish(self, err=None):
        with self._once:
            if self._closed:
                return False
            self._closed = True
            self.recv_err = err
        # 先收尾 Span 再唤醒等待者：调用方从 recv()/invoke 返回时 Span 已关闭。
        if self.trace is not None:
            self.trace.end(err)
        self.recv_q.put(_EOF, force=True)
        self.done.set()
        return True

    def deliver(self, msg, size=0):
        return self.recv_q.put(msg, size)


_EOF = object()

# _BidiQueue.put 的结果：接收成功 / 条数满 / 字节满。
PUT_ACCEPTED = "accepted"
PUT_QUEUE_FULL = "queue_full"
PUT_BUFFER_FULL = "buffer_full"


class _BidiQueue:
    """单条投递队列：waiters（等待者）优先于 backlog。

    同时限制条目数与累计字节数：条数没满但字节超限同样拒绝，
    避免单个大报文或一批中等报文把进程内存打满。
    """

    def __init__(self, max_size, max_bytes=0):
        self._lock = threading.Lock()
        self._items = []
        self._waiters = []
        self._max_size = max_size
        self._max_bytes = max_bytes
        self._bytes = 0

    def put(self, item, size=0, force=False):
        """投递一项，返回 PUT_ACCEPTED / PUT_QUEUE_FULL / PUT_BUFFER_FULL。"""
        with self._lock:
            if self._waiters:
                w = self._waiters.pop(0)
                w["item"] = item
                w["event"].set()
                return PUT_ACCEPTED
            if not force:
                if len(self._items) >= self._max_size:
                    return PUT_QUEUE_FULL
                if self._max_bytes > 0 and self._bytes + size > self._max_bytes:
                    return PUT_BUFFER_FULL
            self._items.append((item, size))
            self._bytes += size
            return PUT_ACCEPTED

    def get(self, timeout):
        with self._lock:
            if self._items:
                item, size = self._items.pop(0)
                self._bytes -= size
                return item
            w = {"item": None, "event": threading.Event()}
            self._waiters.append(w)
        if timeout is not None:
            ok = w["event"].wait(timeout)
            if not ok:
                with self._lock:
                    if w in self._waiters:
                        self._waiters.remove(w)
                        return None
                return w["item"]
        else:
            w["event"].wait()
        return w["item"]


class BidiStream:
    """双向流句柄。send 发送业务消息，recv 接收对端推送，close_send 半关闭，
    close 主动重置流。"""

    def __init__(self, client, stream_id, request_id, state, sock=None):
        self._client = client
        self._stream_id = stream_id
        self._request_id = request_id
        self._state = state
        self._sock = sock if sock is not None else client._sock_ref
        self._send_closed = False
        self._send_lock = threading.Lock()

    def send(self, msg):
        with self._send_lock:
            if self._send_closed:
                raise RuntimeError("send side already closed")
            body = msg.SerializeToString()
            f = frame.Frame(frame_type=frame.FRAME_STREAM_DATA,
                            serialize_type=frame.SERIALIZE_PROTOBUF,
                            consistency_level=frame.CONSISTENCY_AP,
                            stream_id=self._stream_id, request_id=self._request_id,
                            body=body)
            sock = self._sock
            if sock is None:
                raise RpcError("NETWORK", "connection unavailable: reconnecting")
            try:
                self._client._write_frame(sock, f)
            except OSError as exc:
                raise RpcError("NETWORK", "send failed") from exc

    def close_send(self):
        with self._send_lock:
            if self._send_closed:
                return
            self._send_closed = True
        f = frame.Frame(frame_type=frame.FRAME_STREAM_CLOSE,
                        serialize_type=frame.SERIALIZE_PROTOBUF,
                        consistency_level=frame.CONSISTENCY_AP,
                        stream_id=self._stream_id, request_id=self._request_id)
        sock = self._sock
        if sock is None:
            raise RpcError("NETWORK", "connection unavailable: reconnecting")
        try:
            self._client._write_frame(sock, f)
        except OSError as exc:
            raise RpcError("NETWORK", "send failed") from exc

    def recv(self, timeout=None):
        """返回 proto.Message；流正常结束返回 None；异常抛 RpcError。"""
        item = self._state.recv_q.get(timeout)
        if item is _EOF:
            if self._state.recv_err is not None:
                raise self._state.recv_err
            return None
        return item

    def close(self):
        self._state.finish(RpcError("RST", "client closed stream"))
        f = frame.Frame(frame_type=frame.FRAME_STREAM_RST,
                        serialize_type=frame.SERIALIZE_PROTOBUF,
                        consistency_level=frame.CONSISTENCY_AP,
                        stream_id=self._stream_id, request_id=self._request_id,
                        attachments={"error": "client cancelled: stream closed"})
        try:
            sock = self._sock
            if sock is not None:
                self._client._write_frame(sock, f)
        except OSError:
            pass
        self._client._unregister_stream(self._stream_id)


DEFAULT_HEARTBEAT_INTERVAL = 30.0
DEFAULT_HEARTBEAT_TIMEOUT = 5.0
DEFAULT_WRITE_TIMEOUT = 10.0
# 与 Java 对齐：单条连接上未完成的 unary 与流共享该上限。
DEFAULT_MAX_PENDING = 1024
# 单条 bidi 流入站队列上限，与 Java / Go 对齐。
DEFAULT_STREAM_RECV_QUEUE = 64
# 单条 bidi 流入站队列的字节上限，与 Java / Go 对齐：单帧正文可达 10 MiB，
# 只限条数时一条流最多可缓存约 640 MiB。
DEFAULT_STREAM_RECV_BUFFER_BYTES = 32 * 1024 * 1024


class Client:
    def __init__(self, addr, auto_reconnect=True, reconnect_initial=0.1,
                 reconnect_max=30.0, dial_timeout=3.0, logger=None,
                 heartbeat_interval=DEFAULT_HEARTBEAT_INTERVAL,
                 heartbeat_timeout=DEFAULT_HEARTBEAT_TIMEOUT, tls_config=None,
                 metadata=None, compress_type=frame.COMPRESS_NONE,
                 compress_min_bytes=frame.DEFAULT_COMPRESS_MIN_BYTES,
                 write_timeout=DEFAULT_WRITE_TIMEOUT,
                 stream_recv_queue=DEFAULT_STREAM_RECV_QUEUE,
                 stream_recv_buffer_bytes=DEFAULT_STREAM_RECV_BUFFER_BYTES,
                 tracer=None):
        """addr: (host, port)；auto_reconnect: 连接意外断开后指数退避重连，默认开启。
        显式传 False 可关闭。logger=None 使用写入 stderr 的默认结构化 logger。
        tls_config: racerpc.tls.TlsConfig；None 保持明文。TLS 配置会复用于重连。
        metadata: 随每次调用发送的 attachments（authToken/caller/traceId 等），
        路由键 serviceKey/methodName 由框架写入，不允许覆盖。
        compress_type: COMPRESS_NONE | COMPRESS_GZIP，仅压缩请求/流数据 body。
        compress_min_bytes: body 达到该字节数才压缩，0 表示所有非空 body 都压缩，
        负数回落到 DEFAULT_COMPRESS_MIN_BYTES。
        write_timeout: 单帧写超时秒数，默认 10 秒，<=0 关闭。
        stream_recv_queue: 每条 bidi 流入站队列上限，默认 64。
        stream_recv_buffer_bytes: 每条 bidi 流入站队列累计正文字节上限，默认 32 MiB。
        tracer: racerpc.tracing.Tracer 实现；None 表示不采集，但仍会生成并透传 traceId。"""
        if (not math.isfinite(heartbeat_interval) or heartbeat_interval < 0
                or not math.isfinite(heartbeat_timeout) or heartbeat_timeout <= 0):
            raise ValueError("heartbeat requires finite interval >= 0 and timeout > 0 (seconds)")
        if not math.isfinite(write_timeout) or write_timeout < 0:
            raise ValueError("write_timeout must be finite and >= 0 (seconds)")
        if int(stream_recv_queue) <= 0:
            raise ValueError("stream_recv_queue must be a positive integer")
        if int(stream_recv_buffer_bytes) <= 0:
            raise ValueError("stream_recv_buffer_bytes must be a positive integer")
        self._heartbeat_interval = heartbeat_interval
        self._heartbeat_timeout = heartbeat_timeout
        self._write_timeout = float(write_timeout)
        self._stream_recv_queue = int(stream_recv_queue)
        self._stream_recv_buffer_bytes = int(stream_recv_buffer_bytes)
        if compress_type not in (frame.COMPRESS_NONE, frame.COMPRESS_GZIP):
            raise ValueError("compress_type must be COMPRESS_NONE or COMPRESS_GZIP")
        self._compress_type = compress_type
        self._compress_min_bytes = compress_min_bytes
        self.addr = addr
        self._logger = logger if logger is not None else default_logger()
        self._metadata = dict(metadata or {})
        self._tracer = tracer
        self._tls_config = tls_config
        self._tls_context = None
        self._tls_server_name = None
        if tls_config is not None and tls_config.enabled:
            self._tls_context = tls_config.create_client_context()
            self._tls_server_name = tls_config.server_name or addr[0]
        try:
            self._sock = self._connect(dial_timeout)
        except OSError as e:
            self._log("warn", "rpc dial failed", addr=addr, err=str(e),
                      dialTimeout=dial_timeout)
            raise
        self._sock.settimeout(None)
        self._log("info", "rpc connected", addr=addr)
        self._conn_lock = threading.Lock()
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._next_id = 1
        self._pending = {}
        self._streams = {}  # stream_id -> _StreamState
        self._streams_lock = threading.Lock()
        self._max_pending = DEFAULT_MAX_PENDING
        # 自动重连
        self._auto_reconnect = auto_reconnect
        self._reconnect_initial = reconnect_initial
        self._reconnect_max = reconnect_max
        self._dial_timeout = dial_timeout
        self._reconnecting = threading.Event()
        self._reconnect_lock = threading.Lock()
        self._stopped = threading.Event()
        self._reader = threading.Thread(target=self._read_loop, args=(self._sock,), daemon=True)
        self._reader.start()

    @property
    def _sock_ref(self):
        with self._conn_lock:
            return self._sock

    def is_reconnecting(self):
        return self._reconnecting.is_set()

    def set_metadata(self, metadata):
        """替换随每次调用发送的 attachments。"""
        self._metadata = dict(metadata or {})

    def metadata(self):
        """返回 attachments 快照。"""
        return dict(self._metadata)

    def set_max_pending(self, n):
        """限制单连接上未完成的 unary 与流数量，<=0 表示不限。

        与 Java setConnectionLimits(maxConnections, pendingPerConnection)
        的 pendingPerConnection 语义一致，超限调用立即抛 RpcError("LIMIT")。
        """
        with self._lock:
            self._max_pending = int(n)

    def set_write_timeout(self, seconds):
        """设置单帧写超时，<=0 关闭。默认 10 秒。

        修改对之后开始的写生效。超时或写失败会关闭当前连接，
        由读循环按既有策略重连。
        """
        seconds = 0.0 if seconds is None or seconds <= 0 else float(seconds)
        if not math.isfinite(seconds):
            raise ValueError("write_timeout must be finite (seconds)")
        self._write_timeout = seconds

    def set_stream_recv_queue(self, n):
        """设置之后创建的 bidi 流入站队列上限，必须为正整数。"""
        size = int(n)
        if size <= 0:
            raise ValueError("stream_recv_queue must be a positive integer")
        self._stream_recv_queue = size

    def set_stream_recv_buffer_bytes(self, n):
        """设置之后创建的 bidi 流入站队列累计字节上限，必须为正整数。

        默认 32 MiB。条数没满但字节超限时同样以 LIMIT 结束该流，
        避免单帧可达 10 MiB 时一条流缓存几百 MiB。
        """
        size = int(n)
        if size <= 0:
            raise ValueError("stream_recv_buffer_bytes must be a positive integer")
        self._stream_recv_buffer_bytes = size

    def _has_capacity_locked(self):
        """判断单连接是否还有在途名额。调用方必须持有 self._lock，
        并按 _lock -> _streams_lock 的顺序读取流数量。"""
        if self._max_pending < 1:
            return True
        with self._streams_lock:
            streams = len(self._streams)
        return len(self._pending) + streams < self._max_pending

    def _attachments(self, service_key, method_name, extra=None):
        """合并静态 metadata、本次调用附加 metadata 与路由键。

        优先级从低到高：set_metadata < 调用参数 metadata < 路由键（框架覆盖）。
        """
        merged = dict(self._metadata)
        merged.update(extra or {})
        merged["serviceKey"] = service_key
        merged["methodName"] = method_name
        return merged

    def set_tracer(self, tracer):
        """替换链路追踪钩子，None 表示关闭采集。对之后发起的调用生效。"""
        self._tracer = tracer

    def _start_trace(self, service_key, method_name, metadata):
        """为本次调用确定 traceId/spanId 并开启 span。

        traceId/spanId 优先沿用上游注入值，缺失时本端生成，与 Java
        TracingClusterInvoker 的语义一致。未配置 tracer 时只透传 ID 不采集，
        下游仍能拿到一条完整可串联的 traceId。
        """
        merged = dict(self._metadata)
        merged.update(metadata or {})
        trace_id = merged.get(tracing.TRACE_ID_HEADER) or tracing.new_trace_id()
        span_id = merged.get(tracing.SPAN_ID_HEADER) or tracing.new_span_id()
        tracer = self._tracer
        if tracer is None:
            return trace_id, span_id, None
        try:
            return trace_id, span_id, tracer.start_span(
                service_key + "#" + method_name, trace_id, span_id)
        except Exception as e:
            # 追踪实现异常不能中断业务调用：降级为只透传 ID。
            self._log("warn", "tracer start_span failed", service=service_key,
                      method=method_name, error=str(e))
            return trace_id, span_id, None

    def _encode(self, f):
        return frame.encode(f, self._compress_type, self._compress_min_bytes)

    def _write_frame(self, sock, f, timeout=None):
        """编码并写一帧。编码失败不触碰 socket；网络写失败立即断开连接。"""
        payload = self._encode(f)
        self._write_payload(sock, payload, timeout)

    def _write_payload(self, sock, payload, timeout=None):
        """在独立写锁内完成一次 sendall，并限制单帧写时长。

        Python 的 socket 超时是连接级状态，也会影响读线程的 recv。读循环
        对 socket.timeout 只继续等待。超时或写失败说明可能只发出了半帧，
        必须关闭整条连接，不能让后续帧在错误边界上继续发送。
        """
        if timeout is None:
            timeout = self._write_timeout
        with self._write_lock:
            previous_timeout = None
            adjusted = timeout > 0
            try:
                if adjusted:
                    previous_timeout = sock.gettimeout()
                    sock.settimeout(timeout)
                sock.sendall(payload)
            except OSError:
                self._on_conn_lost(sock)
                raise
            finally:
                if adjusted:
                    try:
                        sock.settimeout(previous_timeout)
                    except OSError:
                        pass

    def _log(self, level, msg, **fields):
        try:
            self._logger.log(level, msg, **fields)
        except Exception:
            pass

    def _connect(self, timeout):
        sock = socket.create_connection(self.addr, timeout=timeout)
        if self._tls_context is None:
            return sock
        try:
            return self._tls_context.wrap_socket(
                sock, server_hostname=self._tls_server_name)
        except Exception:
            sock.close()
            raise

    def close(self):
        self._stopped.set()
        self._reconnecting.clear()  # 阻止重连循环继续
        with self._conn_lock:
            sock = self._sock
            self._sock = None
        try:
            if sock is not None:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                sock.close()
        except Exception:
            pass

        self._fail_all("connection closed")

    def call(self, service_key, method_name, args, out=None, metadata=None, timeout=None):
        """args: list of proto.Message；out: proto.Message 用于接收返回值。

        metadata: 本次调用额外的 attachments（traceId/spanId/tenantId 等），
        覆盖客户端静态 metadata；路由键始终由框架写入。
        timeout: 本次调用的等待秒数；None 用默认 10 秒，治理层按剩余预算传入。
        """
        if timeout is None:
            timeout = 10.0
        if not (timeout > 0):
            raise ValueError("call timeout must be > 0")
        start = time.time()
        result = "success"
        trace_id, span_id, span = self._start_trace(service_key, method_name, metadata)
        # 本次调用的 trace 上下文并入 attachments，下游据此延续同一条链路。
        metadata = dict(metadata or {})
        metadata[tracing.TRACE_ID_HEADER] = trace_id
        metadata[tracing.SPAN_ID_HEADER] = span_id
        span_error = None
        try:
            body = wire.build_request(service_key, method_name, args)
            with self._lock:
                if not self._has_capacity_locked():
                    result = "error"
                    raise RpcError("LIMIT", "client connection pending limit reached")
                req_id = self._next_id
                self._next_id += 1
                cond = threading.Event()
                self._pending[req_id] = [None, cond]
            f = frame.Frame(frame_type=frame.FRAME_REQUEST, request_id=req_id, body=body,
                            attachments=self._attachments(service_key, method_name, metadata))
            sock = self._sock_ref
            if sock is None:
                result = "error"
                del self._pending[req_id]
                raise RpcError("NETWORK", "connection unavailable: reconnecting")
            try:
                payload = self._encode(f)
            except Exception:
                # 编码失败（正文或附件超限等）必须立即归还在途名额，
                # 否则单连接上限会被一次失败调用永久占用。
                result = "error"
                self._pending.pop(req_id, None)
                raise
            try:
                self._write_payload(sock, payload)
            except OSError as exc:
                result = "error"
                self._pending.pop(req_id, None)
                raise RpcError("NETWORK", "send failed") from exc
            if not cond.wait(timeout=timeout):
                result = "error"
                del self._pending[req_id]
                raise TimeoutError("rpc call timeout")
            resp_frame = self._pending.pop(req_id)[0]
            if resp_frame is None:
                result = "error"
                raise RpcError("NETWORK", "connection closed")
            parsed = wire.parse_response(resp_frame.body)
            if parsed.has_error:
                result = "error"
                raise RpcError(parsed.error_code, parsed.error_message)
            if out is not None and parsed.value_bytes:
                out.ParseFromString(parsed.value_bytes)
            return out
        except BaseException as exc:
            # 记录失败原因后原样抛出：超时、取消、解析错误都会落到 span 上。
            span_error = exc
            raise
        finally:
            if span is not None:
                try:
                    span.end(span_error)
                except Exception as e:
                    self._log("warn", "tracer span end failed", error=str(e))
            metrics.client_request_done(service_key, method_name, result, start)

    def invoke_bidi_stream(self, service_key, method_name, args, new_msg,
                           timeout_millis=0, metadata=None):
        """发起 bidi / client-streaming 调用，返回 BidiStream 句柄。
        new_msg: 工厂，返回用于反序列化对端推送的 proto.Message。
        timeout_millis: 0 表示不限。
        metadata: 本次调用额外的 attachments（traceId/tenantId 等）。"""
        body = wire.build_request(service_key, method_name, args)
        # 一条流一个 Span：STREAM_OPEN 时开启，流终止时由 _StreamState.finish 结束。
        trace_id, span_id, span = self._start_trace(service_key, method_name, metadata)
        trace = _StreamTrace(span, "consumer", service_key, method_name)
        with self._lock:
            if not self._has_capacity_locked():
                err = RpcError("LIMIT", "client connection pending limit reached")
                trace.end(err)
                raise err
            req_id = self._next_id
            self._next_id += 1
            stream_id = req_id & 0x7FFFFFFF
            state = _StreamState(new_msg, self._stream_recv_queue,
                                 self._stream_recv_buffer_bytes, trace=trace)
            with self._streams_lock:
                self._streams[stream_id] = state
        # traceId/spanId 随 STREAM_OPEN 透传，缺失时用本端生成的值，保证整条链路一致。
        atts = self._attachments(service_key, method_name, metadata)
        atts[tracing.TRACE_ID_HEADER] = trace_id
        atts[tracing.SPAN_ID_HEADER] = span_id
        f = frame.Frame(frame_type=frame.FRAME_STREAM_OPEN,
                        serialize_type=frame.SERIALIZE_PROTOBUF,
                        consistency_level=frame.CONSISTENCY_AP,
                        stream_id=stream_id, request_id=req_id, body=body,
                        attachments=atts)
        sock = self._sock_ref
        if sock is None:
            with self._streams_lock:
                self._streams.pop(stream_id, None)
            err = RpcError("NETWORK", "connection unavailable: reconnecting")
            state.finish(err)
            raise err
        try:
            payload = self._encode(f)
        except Exception:
            # 同 unary：编码失败要摘掉流注册并结束状态，避免流名额泄漏。
            with self._streams_lock:
                self._streams.pop(stream_id, None)
            state.finish(RpcError("SERIALIZE", "encode stream open failed"))
            raise
        try:
            self._write_payload(sock, payload)
        except OSError as exc:
            with self._streams_lock:
                self._streams.pop(stream_id, None)
            state.finish(RpcError("NETWORK", "send failed"))
            raise RpcError("NETWORK", "send failed") from exc
        bs = BidiStream(self, stream_id, req_id, state, sock)

        if timeout_millis > 0:
            def _watchdog():
                if state.done.wait(timeout_millis / 1000.0):
                    return
                state.finish(RpcError("TIMEOUT", "stream timeout"))
                bs.close()
            threading.Thread(target=_watchdog, daemon=True).start()

        # 流结束（done）后清理 map
        def _cleanup():
            state.done.wait()
            self._unregister_stream(stream_id)
        threading.Thread(target=_cleanup, daemon=True).start()

        return bs

    def _unregister_stream(self, stream_id):
        with self._streams_lock:
            self._streams.pop(stream_id, None)

    def _read_loop(self, sock):
        selector = None
        watchdog = None
        nonce = 0
        next_probe = time.monotonic() + self._heartbeat_interval
        # bytearray 追加是摊还 O(1)，避免大帧按 4KB 分片到达时反复整体拷贝。
        buf = bytearray()
        try:
            if self._heartbeat_interval:
                selector = selectors.DefaultSelector()
                selector.register(sock, selectors.EVENT_READ)
            while not self._stopped.is_set():
                if selector is not None and watchdog is None:
                    remaining = next_probe - time.monotonic()
                    if remaining <= 0 or not selector.select(remaining):
                        nonce += 1
                        # The deadline covers waiting for the write lock and sendall too.
                        watchdog = threading.Timer(self._heartbeat_timeout, self._expire_probe, (sock,))
                        watchdog.daemon = True
                        watchdog.start()
                        ping = frame.Frame(frame_type=frame.FRAME_HEARTBEAT_PING, request_id=nonce)
                        self._write_frame(sock, ping, self._heartbeat_timeout)
                try:
                    chunk = sock.recv(4096)
                except socket.timeout:
                    # 写线程临时设置连接级超时时，空闲 recv 可能先到期。
                    # 这不是断链，继续等待心跳或下一帧。
                    continue
                if not chunk:
                    break
                buf += chunk
                while buf:
                    try:
                        f, consumed = frame.decode(buf)
                    except frame.ShortReadError:
                        break
                    del buf[:consumed]
                    if (watchdog is not None and f.frame_type == frame.FRAME_HEARTBEAT_PONG
                            and f.request_id == nonce):
                        watchdog.cancel()
                        watchdog = None
                    if selector is not None and watchdog is None:
                        next_probe = time.monotonic() + self._heartbeat_interval
                    self._dispatch(f, sock)
        except (OSError, ValueError, frame.MagicMismatchError, frame.FrameTooLargeError,
                frame.UnsupportedHeaderError, frame.CompressionError):
            pass
        finally:
            if watchdog is not None:
                watchdog.cancel()
            if selector is not None:
                selector.close()
            self._on_conn_lost(sock)

    @staticmethod
    def _expire_probe(sock):
        # Always target the probed socket, including during concurrent close/reconnect.
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def _on_conn_lost(self, stale_sock):
        """read_loop 检测到连接丢失：关闭旧 socket、失败所有在途请求/流，
        若开启 auto_reconnect 且未 close 则启动重连循环。"""
        with self._conn_lock:
            if self._sock is not stale_sock:
                return
            self._sock = None
        try:
            stale_sock.close()
        except Exception:
            pass
        self._fail_all("connection closed")
        if self._stopped.is_set() or not self._auto_reconnect:
            return
        if self._reconnecting.is_set():
            return
        t = threading.Thread(target=self._reconnect_loop, daemon=True)
        t.start()

    def _reconnect_loop(self):
        if not self._reconnect_lock.acquire(blocking=False):
            return  # 已有重连循环在跑
        self._reconnecting.set()
        try:
            backoff = self._reconnect_initial
            while not self._stopped.is_set():
                # 退避等待，可被 close 唤醒
                if self._stopped.wait(backoff):
                    return
                try:
                    sock = self._connect(self._dial_timeout)
                except OSError:
                    backoff = min(backoff * 2, self._reconnect_max)
                    continue
                sock.settimeout(None)
                with self._conn_lock:
                    if self._stopped.is_set():
                        sock.close()
                        return
                    self._sock = sock
                break
            else:
                return
        finally:
            self._reconnecting.clear()
            self._reconnect_lock.release()
        self._reader = threading.Thread(target=self._read_loop, args=(sock,), daemon=True)
        self._reader.start()

    def _dispatch(self, f, sock):
        ft = f.frame_type
        if ft == frame.FRAME_RESPONSE:
            entry = self._pending.get(f.request_id)
            if entry is not None:
                entry[0] = f
                entry[1].set()
            return
        if ft in (frame.FRAME_STREAM_DATA, frame.FRAME_STREAM_CLOSE, frame.FRAME_STREAM_RST):
            self._deliver_stream(f, sock)
            return
        # 未知帧类型：新版本服务端可能引入新帧，decode 已按长度切好帧，跳过并告警即可。
        self._log("warn", "ignoring unsupported RACE frame type",
                  frameType=ft, requestId=f.request_id)

    def _deliver_stream(self, f, sock):
        with self._streams_lock:
            state = self._streams.get(f.stream_id)
        if state is None:
            return
        ft = f.frame_type
        if ft == frame.FRAME_STREAM_DATA:
            state.trace.on_data_frame()
            try:
                msg = state.new_msg()
                msg.ParseFromString(f.body)
            except Exception as e:
                state.finish(RpcError("PARSE", "unmarshal stream data: " + str(e)))
                return
            delivered = state.deliver(msg, len(f.body))
            if delivered == PUT_ACCEPTED:
                return
            if delivered == PUT_BUFFER_FULL:
                reason = "bidi receive buffer full, stream reset"
                log_event = "rpc client bidi receive buffer full"
            else:
                reason = "bidi receive queue full, stream reset"
                log_event = "rpc client bidi receive queue full"
            err = RpcError("LIMIT", reason)
            if not state.finish(err):
                return
            self._log("warn", log_event,
                      streamId=f.stream_id, queueSize=self._stream_recv_queue,
                      bufferBytes=self._stream_recv_buffer_bytes)
            threading.Thread(
                target=self._send_stream_reset,
                args=(sock, f.stream_id, f.request_id, "LIMIT", reason),
                daemon=True).start()
        elif ft == frame.FRAME_STREAM_CLOSE:
            state.finish(None)
        elif ft == frame.FRAME_STREAM_RST:
            attachments = f.attachments or {}
            code = attachments.get("errorCode") or "RST"
            msg = attachments.get("error", "stream reset")
            state.finish(RpcError(code, msg))

    def _send_stream_reset(self, sock, stream_id, request_id, code, message):
        f = frame.Frame(frame_type=frame.FRAME_STREAM_RST,
                        serialize_type=frame.SERIALIZE_PROTOBUF,
                        consistency_level=frame.CONSISTENCY_AP,
                        stream_id=stream_id, request_id=request_id,
                        attachments=frame.reset_attachments(code, message))
        try:
            self._write_frame(sock, f)
        except (OSError, frame.FrameTooLargeError, frame.UnsupportedHeaderError):
            pass

    def _fail_all(self, reason):
        with self._streams_lock:
            states = list(self._streams.values())
        for s in states:
            s.finish(RpcError("CONN", reason))
        with self._lock:
            for req_id, entry in list(self._pending.items()):
                entry[1].set()
