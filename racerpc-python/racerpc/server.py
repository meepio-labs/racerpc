"""Unary + streaming RPC 服务端，与 Java native / Go / Node server 互通。"""
import socket
import threading
import time

from racerpc import context as call_context
from racerpc import frame, wire, metrics, tracing
from racerpc.logging import default_logger
from racerpc.registry import default_register_options
from google.protobuf import message as _pb_message


def _peer_ok(conn):
    try:
        return conn.getpeername()
    except Exception:
        return None


def _abort_conn(conn):
    """写超时或写失败后终止连接。

    发送中途失败时对端可能只收到半个帧，继续复用会让后续帧边界错位，
    所以先 shutdown 唤醒阻塞在 recv 的读线程，再关闭 socket。
    """
    try:
        conn.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        conn.close()
    except OSError:
        pass


_SERIALIZE_TYPE_NAMES = {
    frame.SERIALIZE_PROTOBUF: "PROTOBUF",
    frame.SERIALIZE_HESSIAN2: "HESSIAN2",
    frame.SERIALIZE_JSON: "JSON",
}


def _serialize_type_name(code):
    return _SERIALIZE_TYPE_NAMES.get(code, f"UNKNOWN({code})")


def _reset_code(err):
    """从业务错误里还原线路错误码。

    框架内部拒绝路径沿用 "CODE: message" 文案，这里提取前缀作为 errorCode，
    error 仍保留完整文案，兼容只读取 error 的旧客户端。
    """
    if err is None:
        return "UNKNOWN", "stream failed"
    message = str(err) or "stream failed"
    idx = message.find(": ")
    if 0 < idx <= 32:
        code = message[:idx]
        if ("A" <= code[0] <= "Z" and
                all("A" <= ch <= "Z" or "0" <= ch <= "9" or ch == "_" for ch in code)):
            return code, message
    if isinstance(err, frame.FrameTooLargeError):
        return "SERIALIZE", message
    if isinstance(err, TimeoutError):
        return "TIMEOUT", message
    return "UNKNOWN", message


def _local_advertise_host():
    """取本机第一个非回环 IPv4 地址，取不到时回落到 127.0.0.1。"""
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if not ip.startswith("127."):
                return ip
    except OSError:
        pass
    return "127.0.0.1"


class Handler:
    def handle(self, param_types, param_bytes):
        """返回 proto.Message 或抛异常。"""
        raise NotImplementedError

    def handle_with_context(self, ctx, param_types, param_bytes):
        """带调用上下文的入口。默认委托给 handle，子类可按需覆盖。"""
        return self.handle(param_types, param_bytes)


class StreamHandler:
    """server-streaming：业务实现 handle(param_types, param_bytes, sender)。
    通过 sender.send 推多条结果。正常返回后框架自动结束流，也可以提前调用 sender.close()。"""

    def handle(self, param_types, param_bytes, sender):
        raise NotImplementedError

    def handle_with_context(self, ctx, param_types, param_bytes, sender):
        """带调用上下文的入口。默认委托给 handle，子类可按需覆盖。"""
        return self.handle(param_types, param_bytes, sender)


class BidiStreamHandler:
    """bidi / client-streaming：业务实现 new_client_message 与 handle(recv, sender)。
    recv.recv() 收 client 推送（CloseSend 后返回 None 表示 EOF）；
    sender.send 推回 client。正常返回后框架自动结束流，也可以提前调用 sender.close()。"""

    def new_client_message(self):
        raise NotImplementedError

    def handle(self, recv, sender):
        raise NotImplementedError

    def handle_with_context(self, ctx, recv, sender):
        """带调用上下文的入口。默认委托给 handle，子类可按需覆盖。"""
        return self.handle(recv, sender)


class StreamSender:
    """Provider 端流推送器，与 Go StreamSender / Node sender 语义一致。"""

    def __init__(self, conn, stream_id, request_id, consistency, lock, encode_fn=None):
        self._conn = conn
        self._stream_id = stream_id
        self._request_id = request_id
        self._consistency = consistency
        self._lock = lock
        self._sequence = 0
        self._encode = encode_fn or frame.encode
        self._cancelled = threading.Event()
        self._terminal = False
        self._state_lock = threading.Lock()

    def _check_open(self):
        if self._cancelled.is_set():
            raise StreamCancelledError()
        with self._state_lock:
            if self._terminal:
                raise StreamClosedError("stream already closed")

    def _claim_terminal(self):
        with self._state_lock:
            if self._terminal:
                return False
            self._terminal = True
            return True

    def _mark_terminal(self):
        with self._state_lock:
            self._terminal = True

    def send(self, msg):
        self._check_open()
        self._sequence += 1
        body = msg.SerializeToString() if msg is not None else b""
        f = frame.Frame(frame_type=frame.FRAME_STREAM_DATA,
                        serialize_type=frame.SERIALIZE_PROTOBUF,
                        consistency_level=self._consistency,
                        stream_id=self._stream_id, request_id=self._request_id,
                        sequence=self._sequence, body=body)
        try:
            with self._lock:
                self._conn.sendall(self._encode(f))
        except OSError as e:
            self._mark_terminal()
            _abort_conn(self._conn)
            if isinstance(e, socket.timeout):
                raise StreamClosedError("stream write timeout") from e
            raise StreamClosedError() from e

    def close(self):
        if self._cancelled.is_set():
            return
        if not self._claim_terminal():
            return
        f = frame.Frame(frame_type=frame.FRAME_STREAM_CLOSE,
                        serialize_type=frame.SERIALIZE_PROTOBUF,
                        consistency_level=self._consistency,
                        stream_id=self._stream_id, request_id=self._request_id)
        try:
            with self._lock:
                self._conn.sendall(self._encode(f))
        except OSError:
            _abort_conn(self._conn)

    def error(self, err):
        reset = self._claim_error_frame(err)
        if reset is not None:
            self._write_error_frame(reset)

    def _claim_error_frame(self, err):
        """原子占用终止权并构造 RST，调用方可在其他线程完成写。"""
        if self._cancelled.is_set():
            return None
        if not self._claim_terminal():
            return None
        code, msg = _reset_code(err)
        return frame.Frame(frame_type=frame.FRAME_STREAM_RST,
                           serialize_type=frame.SERIALIZE_PROTOBUF,
                           consistency_level=self._consistency,
                           stream_id=self._stream_id, request_id=self._request_id,
                           attachments=frame.reset_attachments(code, msg))

    def _write_error_frame(self, f):
        try:
            with self._lock:
                self._conn.sendall(self._encode(f))
        except OSError:
            # 连接已不可写，直接断开，避免半帧留在对端的接收缓冲里。
            _abort_conn(self._conn)
        except (frame.FrameTooLargeError, frame.UnsupportedHeaderError):
            # 终止帧本身编码失败，没有更可靠的回传手段，保持连接不变。
            pass

    def cancel(self):
        """客户端已用 STREAM_RST 取消本流：后续 send 抛 StreamCancelledError，不再写连接。"""
        self._cancelled.set()

    def is_cancelled(self):
        return self._cancelled.is_set()

    @property
    def data_frames(self):
        """已推送的 STREAM_DATA 帧数，供链路追踪在流结束时写标签。"""
        return self._sequence


class StreamClosedError(Exception):
    pass


class StreamCancelledError(StreamClosedError):
    """客户端已用 STREAM_RST 取消本次流。message 为对端给出的取消原因。"""

    def __init__(self, reason="client cancelled stream"):
        super().__init__(reason)
        self.reason = reason


class _StreamSenders:
    """本连接上正在执行的 server-streaming 会话，供客户端 STREAM_RST 取消。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._senders = {}

    def register(self, stream_id, sender):
        with self._lock:
            self._senders[stream_id] = sender

    def unregister(self, stream_id, sender):
        with self._lock:
            if self._senders.get(stream_id) is sender:
                del self._senders[stream_id]

    def cancel(self, stream_id):
        """取消指定流，返回是否命中正在执行的会话。"""
        with self._lock:
            sender = self._senders.pop(stream_id, None)
        if sender is None:
            return False
        sender.cancel()
        return True

    def cancel_all(self):
        with self._lock:
            senders = list(self._senders.values())
            self._senders.clear()
        for sender in senders:
            sender.cancel()


class BidiReceiver:
    """服务端接收 client 推送。recv() 返回 proto.Message 或 None（EOF）。"""

    def __init__(self, new_msg, recv_queue_size, recv_buffer_bytes=0):
        self._new_msg = new_msg
        self._q = _BidiQueue(recv_queue_size, recv_buffer_bytes)
        self._once = threading.Lock()
        self._closed = False
        self._error = None
        self._sender = None

    def recv(self, timeout=None):
        item = self._q.get(timeout)
        if item is _EOF:
            if self._error is not None:
                raise self._error
            return None
        return item

    def _deliver(self, msg, size=0):
        return self._q.put(msg, size=size)

    def _bind_sender(self, sender):
        self._sender = sender

    def _close(self):
        with self._once:
            if self._closed:
                return
            self._closed = True
        self._q.put(_EOF, force=True)

    def _fail(self, err):
        """对端 RST：唤醒 recv 并抛出该错误，handler 可区分取消与正常 CloseSend。"""
        with self._once:
            if self._closed:
                return False
            self._closed = True
            self._error = err
        self._q.put(_EOF, force=True)
        return True

    def _claim_reset(self, message):
        sender = self._sender
        if sender is None:
            return None
        return sender._claim_error_frame(message)

    def _reset_sender(self, reset_frame):
        """入站溢出：后台发送 LIMIT RST，并阻止业务继续推送该流。"""
        sender = self._sender
        if sender is None:
            return
        try:
            sender._write_error_frame(reset_frame)
        finally:
            sender.cancel()

    def _cancel_sender(self):
        sender = self._sender
        if sender is not None:
            sender.cancel()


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
                # 已被 put 唤醒，回落取值
                return w["item"]
        else:
            w["event"].wait()
        return w["item"]


class Server:
    # 默认 inflight 上限（批次 6⑧）：背压端到端生效的前置。<=0 不限。
    DEFAULT_MAX_INFLIGHT = 1024
    # 默认入站连接上限，与其他 SDK 保持一致。<=0 不限。
    DEFAULT_MAX_CONNECTIONS = 10000
    # 默认 server 侧 handler 超时，对齐 client 默认调用超时。
    DEFAULT_HANDLER_TIMEOUT = 10.0
    # 默认 server 侧单帧写超时，慢客户端不读时避免写线程无限阻塞。<=0 关闭。
    DEFAULT_WRITE_TIMEOUT = 10.0
    # 单条 bidi 流入站队列上限，与 Java / Go 对齐。
    DEFAULT_BIDI_RECV_QUEUE = 64
    # 单条 bidi 流入站累计字节上限（32 MiB），与 Java / Go 对齐。
    DEFAULT_BIDI_RECV_BUFFER_BYTES = 32 * 1024 * 1024

    def __init__(self, addr, tls_config=None, compress_type=frame.COMPRESS_NONE,
                 compress_min_bytes=frame.DEFAULT_COMPRESS_MIN_BYTES, logger=None,
                 tracer=None, require_auth=False, warn_on_disabled_auth=True):
        self.addr = addr
        self._tls_config = tls_config
        self._tls_context = None
        if compress_type not in (frame.COMPRESS_NONE, frame.COMPRESS_GZIP):
            raise ValueError("compress_type must be COMPRESS_NONE or COMPRESS_GZIP")
        self._compress_type = compress_type
        self._compress_min_bytes = compress_min_bytes
        self._handlers = {}
        self._stream_handlers = {}
        self._bidi_handlers = {}
        self._lock = threading.Lock()
        self._ln = None
        self._accept_thread = None
        self._actual_addr = None
        self._rate_limiter = None  # RateLimiter: try_acquire(key, permits) -> bool
        self._rate_limit_key_resolver = None  # (service_key, method_name) -> key
        # 调用方认证与授权（默认关闭）
        self._authenticator = None
        self._access_policy = None
        # 未配置认证时的启动兜底：require_auth 打开时 start() 失败，默认只打告警。
        self._require_auth = bool(require_auth)
        self._warn_on_disabled_auth = bool(warn_on_disabled_auth)
        # 默认 WARN 级别写 stderr，set_logger 可替换。
        self._logger = logger if logger is not None else default_logger()
        self._tracer = tracer
        # 背压与优雅停机
        self._max_inflight = self.DEFAULT_MAX_INFLIGHT
        self._inflight = 0
        self._inflight_lock = threading.Lock()
        self._inflight_cond = threading.Condition(self._inflight_lock)
        # 服务/方法级并发上限（对齐 Java set_service_max_inflight/set_method_max_inflight）
        self._limit_lock = threading.Lock()
        self._service_limits = {}
        self._method_limits = {}
        self._service_inflight = {}
        self._method_inflight = {}
        self._draining = False
        self._stopped = False
        self._conns = set()
        self._conns_lock = threading.Lock()
        self._max_connections = self.DEFAULT_MAX_CONNECTIONS
        self._active_connections = 0
        # handler 超时
        self._handler_timeout = self.DEFAULT_HANDLER_TIMEOUT
        # 单帧写超时（socket 级），连接准入时应用到该 socket
        self._write_timeout = self.DEFAULT_WRITE_TIMEOUT
        self._bidi_recv_queue = self.DEFAULT_BIDI_RECV_QUEUE
        self._bidi_recv_buffer_bytes = self.DEFAULT_BIDI_RECV_BUFFER_BYTES
        # 服务注册（可选）：start 成功后注册，shutdown 在摘流与排空之间注销。
        self._registry = None
        self._instance = None
        self._published = False
        # 异步 unary 执行器（批次 6⑧）：有界线程池 + 有界队列，
        # 队列满 → dispatch 快速失败回 LIMIT（背压自然传导，不阻塞 read loop）。
        self._executor = None
        self._executor_lock = threading.Lock()

    def register(self, service_key, method_name, handler):
        with self._lock:
            self._handlers[service_key + "#" + method_name] = handler

    def _encode(self, f):
        return frame.encode(f, self._compress_type, self._compress_min_bytes)

    def register_stream(self, service_key, method_name, handler):
        """注册 server-streaming 服务。handler: StreamHandler 实例。"""
        with self._lock:
            self._stream_handlers[service_key + "#" + method_name] = handler

    def register_bidi_stream(self, service_key, method_name, handler):
        """注册 bidi / client-streaming 服务。handler: BidiStreamHandler 实例。"""
        with self._lock:
            self._bidi_handlers[service_key + "#" + method_name] = handler

    def set_rate_limiter(self, limiter, key_resolver=None):
        """注入 Provider 限流器，需实现 try_acquire(key, permits)->bool。

        key_resolver(service_key, method_name) 可返回方法级或其他维度的键；
        省略或返回空值时沿用 service_key。每次准入记录 allow/limit 指标。
        """
        self._rate_limiter = limiter
        self._rate_limit_key_resolver = key_resolver

    def _admit_rate_limit(self, parsed):
        if self._rate_limiter is None:
            return True
        key = parsed.service_key
        if self._rate_limit_key_resolver is not None:
            key = self._rate_limit_key_resolver(
                parsed.service_key, parsed.method_name) or parsed.service_key
        allowed = bool(self._rate_limiter.try_acquire(key, 1))
        metrics.ratelimit_decision(
            parsed.service_key, "allow" if allowed else "limit")
        return allowed

    def set_authenticator(self, fn):
        """启用调用方认证。fn(auth_request) 返回可信 principal，返回空值或抛错即拒绝。

        auth_request 是 dict：service_key/method_name/protocol/caller/token/metadata。
        caller/token 在认证通过前只是调用方声明。传 None 关闭认证（默认）。
        实现应快速且线程安全；需要远程校验时请在实现内部缓存结果。
        """
        self._authenticator = fn

    def set_access_policy(self, fn):
        """认证通过后的服务/方法级授权策略 fn(principal, auth_request)->bool；
        None 表示允许任意已认证调用方。"""
        self._access_policy = fn

    def is_authentication_enabled(self):
        return self._authenticator is not None

    def set_require_auth(self, require):
        """要求 start() 前必须配置 authenticator；未配置时启动失败而不是静默放行。"""
        self._require_auth = bool(require)

    def set_warn_on_disabled_auth(self, warn):
        """未配置认证时是否在启动阶段打告警，默认开启。"""
        self._warn_on_disabled_auth = bool(warn)

    def _check_authentication_on_start(self):
        if self._authenticator is not None:
            return
        if self._require_auth:
            raise RuntimeError(
                "authentication is required but no authenticator is configured;"
                " call set_authenticator or turn require_auth off")
        if self._warn_on_disabled_auth:
            self._log("warn", "rpc server starts without authentication",
                      addr=self.addr,
                      hint="call set_authenticator or enable require_auth to enforce it")

    def _authorize(self, f, parsed):
        """执行认证与授权，返回 (principal, code, message)；code 为空表示通过。
        认证器/策略抛错分别收敛为 UNAUTHORIZED/FORBIDDEN，不向调用方泄漏堆栈。"""
        auth = self._authenticator
        if auth is None:
            return "", "", ""
        metadata = dict(f.attachments or {})
        req = {
            "service_key": parsed.service_key,
            "method_name": parsed.method_name,
            "protocol": "native",
            "caller": metadata.get("caller", ""),
            "token": metadata.get("authToken", ""),
            "metadata": metadata,
        }
        try:
            principal = auth(req)
        except Exception as e:
            return "", "UNAUTHORIZED", str(e)
        if not principal:
            return "", "UNAUTHORIZED", "authentication rejected"
        policy = self._access_policy
        if policy is not None:
            try:
                allowed = policy(principal, req)
            except Exception as e:
                return "", "FORBIDDEN", str(e)
            if not allowed:
                return "", "FORBIDDEN", (
                    "caller %s cannot invoke %s#%s" % (
                        principal, parsed.service_key, parsed.method_name))
        return principal, "", ""

    def set_logger(self, logger):
        """注入结构化 logger，需实现 log(level, msg, **fields)。None 恢复默认 logger。"""
        self._logger = logger if logger is not None else default_logger()

    def set_tracer(self, tracer):
        """注入链路追踪钩子。None 关闭采集；对之后到达的请求生效。"""
        self._tracer = tracer

    def _start_span(self, name, trace_id, span_id):
        """按当前配置开启服务端 span；未配置 tracer 时返回 None。"""
        tracer = self._tracer
        if tracer is None:
            return None
        try:
            return tracer.start_span(name, trace_id, span_id)
        except Exception as e:
            # 追踪实现异常不能影响请求处理：降级为不采集。
            self._log("warn", "tracer start_span failed", span=name, error=str(e))
            return None

    def _end_span(self, span, error):
        """结束 span，追踪实现抛出的异常不影响响应回写。"""
        if span is None:
            return
        try:
            span.end(error)
        except Exception as e:
            self._log("warn", "tracer span end failed", error=str(e))

    def _start_stream_span(self, f, service, method):
        """开启 Provider 侧流式 Span，返回 (span, trace_id, span_id)。

        traceId/spanId 沿用 STREAM_OPEN attachments 里的上游值，缺失时本端生成，
        写进 handler 上下文后由 handler 发起的下游调用继续沿用。
        """
        inbound = f.attachments or {}
        trace_id = inbound.get(tracing.TRACE_ID_HEADER) or tracing.new_trace_id()
        span_id = inbound.get(tracing.SPAN_ID_HEADER) or tracing.new_span_id()
        span = None
        if service and method:
            span = self._start_span(service + "#" + method, trace_id, span_id)
        tracing.tag_span(span, "serviceKey", service)
        tracing.tag_span(span, "method", method)
        tracing.tag_span(span, "streamRole", "provider")
        return span, trace_id, span_id

    def _end_stream_span(self, span, sender, error):
        """结束流式 Provider Span：先写 stream 标签与已发送数据帧数量，再关闭。

        一条流一个 Span，STREAM_DATA 只计数，不逐帧上报。
        """
        if span is None:
            return
        sent = 0
        if sender is not None:
            sent = getattr(sender, "data_frames", 0) or 0
        tracing.tag_span(span, "stream", "true")
        tracing.tag_span(span, "streamDataFrames", str(sent))
        self._end_span(span, error)

    def _trace_stream_rejected(self, f, service, method, code, message):
        """准入拒绝发生在 handler 之前：回写 RST 前留一个以拒绝原因结束的短 Span。

        service/method 未知时回退到 STREAM_OPEN attachments。
        """
        inbound = f.attachments or {}
        svc = service or inbound.get("serviceKey")
        mth = method or inbound.get("methodName")
        if not svc or not mth:
            return
        span, _, _ = self._start_stream_span(f, svc, mth)
        self._end_stream_span(span, None,
                              tracing.RejectedError(code + ": " + message))

    def _log(self, level, msg, **fields):
        try:
            self._logger.log(level, msg, **fields)
        except Exception:
            # 日志不应影响主流程
            pass

    def set_max_inflight(self, n):
        """设置 Provider 端 inflight 并发上限（<=0 不限）。溢出回 LIMIT: server busy。"""
        self._max_inflight = n

    def set_service_max_inflight(self, service_key, n):
        """设置服务级 unary 并发上限，与全局 inflight 上限同时生效。
        未配置方法级上限时按服务级配额判定，溢出回 LIMIT: server busy。"""
        if not service_key or not str(service_key).strip():
            raise ValueError("service limit requires a service key")
        if n <= 0:
            raise ValueError("service limit requires a positive max-inflight")
        with self._limit_lock:
            self._service_limits[service_key] = int(n)

    def set_method_max_inflight(self, service_key, method_name, n):
        """设置单实例 unary 方法的并发上限，优先于服务级上限。
        同一服务下的同名重载共享配额，溢出回 LIMIT: server busy。"""
        if (not service_key or not str(service_key).strip()
                or not method_name or "#" in method_name):
            raise ValueError(
                "method limit requires a service key and a method name without '#'")
        if n <= 0:
            raise ValueError("method limit requires a positive max-inflight")
        with self._limit_lock:
            self._method_limits[service_key + "#" + method_name] = int(n)

    def _admit_inflight_limits(self, service_key, method_name):
        """占用方法级或服务级并发额度，返回 (scope, release, ok)。"""
        key = service_key + "#" + method_name
        with self._limit_lock:
            limit = self._method_limits.get(key)
            if limit:
                if self._method_inflight.get(key, 0) >= limit:
                    return "method", None, False
                self._method_inflight[key] = self._method_inflight.get(key, 0) + 1
                metrics.method_inflight(
                    service_key, method_name, self._method_inflight[key])
                return "method", (lambda: self._release_inflight_limit(key, True)), True
            limit = self._service_limits.get(service_key)
            if limit:
                if self._service_inflight.get(service_key, 0) >= limit:
                    return "service", None, False
                self._service_inflight[service_key] = (
                    self._service_inflight.get(service_key, 0) + 1)
                metrics.service_inflight(service_key, self._service_inflight[service_key])
                return "service", (lambda: self._release_inflight_limit(service_key, False)), True
        return "", None, True

    def _release_inflight_limit(self, key, method):
        """归还服务/方法级额度，计数不会降到 0 以下。"""
        with self._limit_lock:
            counters = self._method_inflight if method else self._service_inflight
            remaining = max(0, counters.get(key, 0) - 1)
            if remaining == 0:
                counters.pop(key, None)
            else:
                counters[key] = remaining
        if method:
            service, name = key.rsplit("#", 1) if "#" in key else (key, "")
            metrics.method_inflight(service, name, remaining)
            return
        metrics.service_inflight(key, remaining)

    def set_max_connections(self, n):
        """设置入站连接上限（<=0 不限）。超过上限的新连接会被立即关闭。"""
        with self._conns_lock:
            self._max_connections = n

    def set_handler_timeout(self, seconds):
        """设置 server 侧 handler 超时（秒）。超时回 TIMEOUT，handler 线程仍会跑完
        （Python 无法强杀线程），inflight 在 handler 真正结束时释放。<=0 不限。"""
        self._handler_timeout = float(seconds) if seconds else 0.0

    def set_write_timeout(self, seconds):
        """设置 server 侧单帧写超时（秒），<=0 关闭。

        超时或写失败会直接关闭连接：已经写出的半帧会让对端帧边界错位。
        修改对之后建立的连接生效，已建立的连接沿用各自 socket 的超时。"""
        self._write_timeout = float(seconds) if seconds else 0.0

    def set_bidi_recv_queue(self, n):
        """设置之后创建的 bidi 流入站队列上限，必须为正整数。"""
        size = int(n)
        if size <= 0:
            raise ValueError("bidi_recv_queue must be a positive integer")
        self._bidi_recv_queue = size

    def set_bidi_recv_buffer_bytes(self, n):
        """设置之后创建的 bidi 流入站累计字节上限，必须为正整数。

        条数上限与字节上限同时生效：先到者拒绝，回 LIMIT RST，
        只重置该流，连接上其他流与 unary 调用不受影响。
        """
        size = int(n)
        if size <= 0:
            raise ValueError("bidi_recv_buffer_bytes must be a positive integer")
        self._bidi_recv_buffer_bytes = size

    def set_tls_config(self, tls_config):
        """配置 native 监听 TLS；需要在 start 前调用。None 保持明文。"""
        self._tls_config = tls_config

    def publish(self, registry, instance):
        """绑定注册中心与自身实例：start 成功后注册，shutdown 在摘流与排空之间注销。
        instance.host 留空时取监听地址，监听通配地址时取本机网卡地址；
        instance.port 为 0 时取实际监听端口，便于监听端口 0 的容器环境。"""
        with self._lock:
            self._registry = registry
            self._instance = instance
            self._published = False

    def _register_self(self):
        """把自身实例写入注册中心。失败向上抛出，由 start 决定是否继续服务。"""
        with self._lock:
            registry = self._registry
            instance = self._instance
        if registry is None:
            return
        instance = self._advertised(instance)
        registry.register(instance, default_register_options())
        with self._lock:
            self._instance = instance
            self._published = True
        self._log("info", "rpc registered", service=instance.service_key,
                  addr=instance.address())

    def _unregister_self(self):
        """注销自身实例。幂等：没有注册过或已注销时直接返回。"""
        with self._lock:
            registry = self._registry
            instance = self._instance
            published = self._published
            self._published = False
        if registry is None or not published:
            return
        try:
            registry.unregister(instance)
        except Exception as e:
            self._log("warn", "rpc unregister failed", service=instance.service_key,
                      addr=instance.address(), err=str(e))
            return
        self._log("info", "rpc unregistered", service=instance.service_key,
                  addr=instance.address())

    def _advertised(self, instance):
        """补齐注册实例的 host/port/transport_type。"""
        host, port = instance.host, instance.port
        if (not host or port == 0) and self._actual_addr is not None:
            bound_host, bound_port = self._actual_addr
            if not host:
                host = bound_host
            if port == 0:
                port = bound_port
        if host in ("", "0.0.0.0", "::", "[::]"):
            host = _local_advertise_host()
        if not instance.transport_type:
            instance.transport_type = "native"
        instance.host = host
        instance.port = port
        return instance

    def _get_executor(self):
        """惰性创建 ThreadPoolExecutor：max_workers = inflight 上限。
        并发上限由 _acquire_inflight 在 dispatch 时把关（inflight semaphore 先挡，
        executor 队列不会溢出），队列用默认无界即可。"""
        with self._executor_lock:
            if self._executor is None:
                from concurrent.futures import ThreadPoolExecutor
                cap = self._max_inflight if self._max_inflight > 0 else 1024
                self._executor = ThreadPoolExecutor(
                    max_workers=cap, thread_name_prefix="rpc-server")
            return self._executor

    def inflight(self):
        with self._inflight_lock:
            return self._inflight

    def is_draining(self):
        return self._draining

    def readiness(self):
        """返回就绪状态快照，字段与 Java 侧 Readiness 对齐。

        ``listening`` 表示 listener 已绑定（start 成功且未 stop），``draining``
        表示正在优雅停机、新请求会被拒。``reason`` 取 serving / draining /
        listener-not-bound，可直接作为健康检查的 detail 输出。
        """
        listening = self._ln is not None and not self._stopped
        draining = self._draining
        if draining:
            reason = "draining"
        elif not listening:
            reason = "listener-not-bound"
        else:
            reason = "serving"
        return {
            "ready": listening and not draining,
            "listening": listening,
            "draining": draining,
            "addr": self._actual_addr,
            "inflight": self.inflight(),
            "reason": reason,
        }

    def is_ready(self):
        """就绪判定：listener 已绑定且未进入摘流。供健康检查 / K8s 探针直接调用。"""
        return self.readiness()["ready"]

    def _acquire_inflight(self):
        """占一个 inflight 额度。draining 或超限时返回 False。"""
        if self._draining:
            return False
        if self._max_inflight <= 0:
            with self._inflight_lock:
                self._inflight += 1
            return True
        with self._inflight_lock:
            if self._inflight >= self._max_inflight:
                return False
            self._inflight += 1
            return True

    def _release_inflight(self):
        with self._inflight_lock:
            self._inflight -= 1
            if self._inflight <= 0:
                self._inflight = 0
                self._inflight_cond.notify_all()

    def shutdown(self, timeout=10.0):
        """优雅停机：markDraining 拒新请求 → 注销实例 → 等 inflight 归零或超时 → 关 listener。
        先摘流再注销，能覆盖注册中心通知延迟期间仍在发进来的新请求。
        返回是否在超时前归零。"""
        self._draining = True
        self._log("info", "rpc shutdown: draining started", addr=self._actual_addr,
                  inflight=self.inflight())
        self._unregister_self()
        drained = self._wait_inflight(timeout)
        self.stop()
        # 关 executor：等在途 worker 完成（wait=True）。stop 已关 listener，新请求不会再进 executor。
        with self._executor_lock:
            ex = self._executor
            self._executor = None
        if ex is not None:
            try:
                ex.shutdown(wait=True)
            except Exception:
                pass
        self._log("info", "rpc shutdown: done", addr=self._actual_addr,
                  drained=drained, inflight=self.inflight())
        return drained

    def _wait_inflight(self, timeout):
        deadline = time.time() + timeout
        with self._inflight_lock:
            while self._inflight > 0:
                remaining = deadline - time.time()
                if remaining <= 0:
                    return False
                self._inflight_cond.wait(remaining)
            return True

    def start(self):
        self._check_authentication_on_start()
        if self._tls_config is not None and self._tls_config.enabled:
            self._tls_context = self._tls_config.create_server_context()
        try:
            self._ln = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._ln.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self._ln.bind(self.addr)
            self._ln.listen(128)
        except OSError as e:
            self._log("error", "rpc listen failed", addr=self.addr, err=str(e))
            raise
        host, port = self._ln.getsockname()[:2]
        self._actual_addr = (host, port)
        self._log("info", "rpc listening", addr=self._actual_addr)
        # 先注册再接受连接：消费者发现该实例时，端口已经在监听。
        try:
            self._register_self()
        except Exception:
            try:
                self._ln.close()
            except Exception:
                pass
            raise
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()

    def actual_addr(self):
        return self._actual_addr

    def stop(self):
        self._stopped = True
        self._unregister_self()

        ln = self._ln
        if ln is not None:
            try:
                ln.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        try:
            ln.close()
        except Exception:
            pass

        # 唤醒可能仍阻塞在 accept() 的线程。Linux 上 close() 释放文件描述符后，
        # 阻塞中的 accept() 仍持有监听 socket 的引用，端口会短暂继续接受连接，
        # 导致 stop() 返回后还能多服务一个客户端。shutdown 和本地探针连接确保
        # accept() 立即返回，join 保证 stop() 返回时监听线程已经退出。
        if ln is not None and self._actual_addr is not None:
            try:
                probe = socket.create_connection(self._actual_addr, timeout=0.2)
                probe.close()
            except OSError:
                pass
        accept_thread = self._accept_thread
        if accept_thread is not None and accept_thread is not threading.current_thread():
            accept_thread.join(timeout=0.5)

    def disconnect_all(self):
        """强制关闭所有活跃 client 连接（测试/运维用，模拟连接中断）。"""
        with self._conns_lock:
            conns = list(self._conns)
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                c.close()
            except Exception:
                pass

    def _accept_loop(self):
        while not self._stopped:
            try:
                conn, _ = self._ln.accept()
            except OSError:
                return
            if self._stopped:
                try:
                    conn.close()
                except Exception:
                    pass
                return
            with self._conns_lock:
                if self._max_connections > 0 and self._active_connections >= self._max_connections:
                    rejected = True
                else:
                    self._active_connections += 1
                    rejected = False
            if rejected:
                self._log("warn", "rpc reject connection: max connections reached",
                          addr=_peer_ok(conn), max=self._max_connections)
                try:
                    conn.close()
                except Exception:
                    pass
                continue
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        try:
            self._serve_admitted(conn)
        finally:
            with self._conns_lock:
                self._active_connections = max(0, self._active_connections - 1)

    def _serve_admitted(self, conn):
        if self._write_timeout > 0:
            # 同一个 socket 超时同时约束 TLS 握手、recv 与 sendall；
            # 读循环里单独吞掉 socket.timeout，空闲连接不会被误关。
            conn.settimeout(self._write_timeout)
        if self._tls_context is not None:
            try:
                conn = self._tls_context.wrap_socket(conn, server_side=True)
            except OSError as e:
                self._log("warn", "rpc TLS handshake failed", err=str(e))
                try:
                    conn.close()
                except Exception:
                    pass
                return
        with self._conns_lock:
            self._conns.add(conn)
        # bytearray 追加是摊还 O(1)，避免大帧按 4KB 分片到达时反复整体拷贝。
        buf = bytearray()
        conn_lock = threading.Lock()
        bidi_streams = {}  # stream_id -> BidiReceiver
        bidi_lock = threading.Lock()
        stream_senders = _StreamSenders()
        try:
            while True:
                try:
                    chunk = conn.recv(4096)
                except socket.timeout:
                    # 写超时用的 socket 超时也会作用在 recv 上，空闲连接继续等。
                    continue
                except OSError as e:
                    if conn.fileno() == -1:
                        # 写超时等路径已主动关连接，读线程随之退出属于预期。
                        self._log("debug", "rpc conn closed",
                                  addr=_peer_ok(conn))
                    else:
                        self._log("warn", "rpc conn read error",
                                  addr=_peer_ok(conn), err=str(e))
                    self._fail_bidi_all(bidi_streams, bidi_lock)
                    stream_senders.cancel_all()
                    return
                if not chunk:
                    self._fail_bidi_all(bidi_streams, bidi_lock)
                    stream_senders.cancel_all()
                    return
                buf += chunk
                while True:
                    try:
                        f, consumed = frame.decode(buf)
                    except frame.ShortReadError:
                        break
                    except frame.MagicMismatchError:
                        self._fail_bidi_all(bidi_streams, bidi_lock)
                        return
                    except frame.FrameTooLargeError as e:
                        self._log("warn", "rpc frame too large, closing connection",
                                  addr=_peer_ok(conn), err=str(e))
                        self._fail_bidi_all(bidi_streams, bidi_lock)
                        return
                    except (frame.UnsupportedHeaderError, frame.CompressionError) as e:
                        self._log("warn", "rpc unsupported frame header, closing connection",
                                  addr=_peer_ok(conn), err=str(e))
                        self._fail_bidi_all(bidi_streams, bidi_lock)
                        return
                    del buf[:consumed]
                    self._handle(conn, f, conn_lock, bidi_streams, bidi_lock, stream_senders)
        finally:
            stream_senders.cancel_all()
            with self._conns_lock:
                self._conns.discard(conn)
            try:
                conn.close()
            except Exception:
                pass

    def _fail_bidi_all(self, bidi_streams, bidi_lock):
        with bidi_lock:
            for recv in bidi_streams.values():
                recv._close()

    def _handle(self, conn, f, conn_lock, bidi_streams, bidi_lock, stream_senders):
        ft = f.frame_type
        if ft == frame.FRAME_HEARTBEAT_PING:
            pong = frame.Frame(frame_type=frame.FRAME_HEARTBEAT_PONG, request_id=f.request_id)
            try:
                with conn_lock:
                    conn.sendall(self._encode(pong))
            except OSError:
                _abort_conn(conn)
            return
        if ft == frame.FRAME_REQUEST:
            self._dispatch_unary(conn, f, conn_lock)
            return
        if ft == frame.FRAME_STREAM_OPEN:
            self._handle_stream_open(conn, f, conn_lock, bidi_streams, bidi_lock, stream_senders)
            return
        if ft == frame.FRAME_STREAM_DATA:
            self._deliver_bidi_data(f, bidi_streams, bidi_lock)
            return
        if ft == frame.FRAME_STREAM_CLOSE:
            self._close_bidi_recv(f, bidi_streams, bidi_lock)
            return
        if ft == frame.FRAME_STREAM_RST:
            reason = (f.attachments or {}).get("error", "client cancelled stream")
            if self._cancel_bidi(f, bidi_streams, bidi_lock, reason):
                self._log("info", "rpc bidi stream cancelled by client",
                          streamId=f.stream_id, reason=reason)
            elif stream_senders.cancel(f.stream_id):
                self._log("info", "rpc server stream cancelled by client",
                          streamId=f.stream_id, reason=reason)
            return
        # 未知帧类型或方向不对的帧：帧边界由 decode 保证，跳过并告警，不关连接。
        self._log("warn", "ignoring unsupported RACE frame type",
                  frameType=ft, requestId=f.request_id)

    def _send_unary_resp(self, conn, f, conn_lock, body):
        """串行化 conn 写（conn_lock 已是 per-conn）。"""
        resp = frame.Frame(frame_type=frame.FRAME_RESPONSE,
                           request_id=f.request_id, body=body)
        try:
            with conn_lock:
                conn.sendall(self._encode(resp))
        except OSError:
            _abort_conn(conn)

    def _encode_unary_response(self, value, request_id):
        """编码成功响应；失败时返回可传输的 SERIALIZE 错误正文。"""
        try:
            body = wire.build_response(value)
            if len(body) > frame.MAX_BODY_LENGTH:
                raise ValueError(
                    f"bodyLength {len(body)} exceeds limit {frame.MAX_BODY_LENGTH}")
            return body, True
        except Exception as e:
            self._log("warn", "rpc response encode failed",
                      requestId=request_id, error=str(e))
            return wire.build_error_response(
                "SERIALIZE", "provider failed to encode response"), False

    def _dispatch_unary(self, conn, f, conn_lock):
        """read loop 线程执行：摘流/背压快路径判断同步完成并回拒绝响应；
        通过后提交 executor 异步执行 handler（批次 6⑧），让同连接多请求并发、
        inflight 上限端到端生效。"""
        # 序列化校验：SDK 只实现 protobuf wire，按 protobuf 解析 HESSIAN2/JSON 字节
        # 会得到与真实原因无关的解析报错，因此在解析 body 之前直接回 SERIALIZE。
        if f.serialize_type != frame.SERIALIZE_PROTOBUF:
            self._log("warn", "rpc reject: unsupported serializeType",
                      requestId=f.request_id, serializeType=f.serialize_type)
            body = wire.build_error_response(
                "SERIALIZE", "provider does not accept " + _serialize_type_name(f.serialize_type))
            self._send_unary_resp(conn, f, conn_lock, body)
            return
        # 摘流：快路径
        if self._draining:
            self._log("warn", "rpc reject: draining", requestId=f.request_id)
            body = wire.build_error_response("NETWORK", "server draining")
            self._send_unary_resp(conn, f, conn_lock, body)
            return
        # 背压：快路径
        if not self._acquire_inflight():
            self._log("warn", "rpc reject: inflight full",
                      requestId=f.request_id, inflight=self.inflight())
            body = wire.build_error_response("LIMIT", "server busy")
            self._send_unary_resp(conn, f, conn_lock, body)
            return
        # 提交 executor 异步执行；executor 在 shutdown 时关闭，关闭后 submit 抛 RuntimeError，
        # 兜底释放 inflight 并回 NETWORK。
        try:
            ex = self._get_executor()
            ex.submit(self._handle_unary_async, conn, f, conn_lock)
        except RuntimeError:
            self._release_inflight()
            body = wire.build_error_response("NETWORK", "server shutting down")
            self._send_unary_resp(conn, f, conn_lock, body)

    def _handle_unary_async(self, conn, f, conn_lock):
        """worker 线程执行：解析→限流→handler→写回。
        inflight 释放时机（批次 6⑧ 核验要点）：进入内层 handler 线程后，
        inflight 在 handler 真正结束（正常返回/异常/超时后跑完）时由内层 finally 释放——
        这样慢 handler 超时后即便响应已回写，其占用的 inflight 仍可见，背压不会低估真实在途工作，
        孤儿线程不会无上限累积。早退路径（解析失败/限流命中/无 handler）不进内层线程，
        由外层 finally 兜底释放。released 标志避免 double-release。
        handler 超时：主逻辑用 Event.wait 判超时，超时回 TIMEOUT，
        handler 线程仍跑完（Python 无法强杀）。"""
        start = time.time()
        metrics.server_request_start()
        svc = "unknown"
        mth = "unknown"
        result = "error"
        # 共享释放标志：用 list 做可变容器（threading.local 线程隔离不适用，需主线程与 worker 共享）。
        released = [False]
        rel_lock = threading.Lock()
        handler_started = False
        # 服务/方法级额度归还函数；未配置上限时保持 None。
        limit_release = [None]
        # 链路追踪：service/method 解析成功后开启 span，由 handler 线程或早退路径结束一次。
        span = [None]
        span_error = [None]
        # 拒绝路径要在回写错误之前结束 span，客户端拿到拒绝响应时 span 必然已关闭。
        # 结束动作做成一次性：早退路径与 finally 兜底不会重复上报。
        span_ended = [False]
        span_end_lock = threading.Lock()

        def _end_span_once(error):
            with span_end_lock:
                if span_ended[0]:
                    return
                span_ended[0] = True
            self._end_span(span[0], error)

        def _release_once():
            with rel_lock:
                if released[0]:
                    return
                released[0] = True
            if limit_release[0] is not None:
                limit_release[0]()
            self._release_inflight()

        try:
            try:
                parsed = wire.parse_request(f.body)
                svc = parsed.service_key
                mth = parsed.method_name
            except Exception as e:
                result = "error"
                body = wire.build_error_response("BAD_REQUEST", "parse request: " + str(e))
                self._send_unary_resp(conn, f, conn_lock, body)
                return
            # traceId/spanId 沿用上游注入值，缺失时本端生成后写进 handler 上下文，
            # handler 里发起的下游调用据此延续同一条链路。
            trace_id = ((f.attachments or {}).get(call_context.TRACE_ID)
                        or tracing.new_trace_id())
            span_id = ((f.attachments or {}).get(call_context.SPAN_ID)
                       or tracing.new_span_id())
            span[0] = self._start_span(svc + "#" + mth, trace_id, span_id)
            # 认证/授权：在限流与 handler 之前完成，拒绝请求不占用业务槽位
            principal, code, message = self._authorize(f, parsed)
            if code:
                result = "error"
                self._log("warn", "rpc auth rejected", service=parsed.service_key,
                          method=parsed.method_name, requestId=f.request_id, code=code)
                body = wire.build_error_response(code, message)
                _end_span_once(tracing.RejectedError())
                self._send_unary_resp(conn, f, conn_lock, body)
                return
            if principal:
                self._log("debug", "rpc authenticated", service=parsed.service_key,
                          method=parsed.method_name, principal=principal)
            # 服务/方法级并发隔离：慢方法只耗尽自己的配额，不挤占其他方法
            scope, release, admitted = self._admit_inflight_limits(
                parsed.service_key, parsed.method_name)
            if not admitted:
                result = "error"
                self._log("warn", "rpc reject: inflight limit full",
                          service=parsed.service_key, method=parsed.method_name,
                          scope=scope, requestId=f.request_id)
                body = wire.build_error_response("LIMIT", "server busy")
                _end_span_once(tracing.RejectedError())
                self._send_unary_resp(conn, f, conn_lock, body)
                return
            limit_release[0] = release
            # 限流：命中回 LIMIT，不进 handler
            if not self._admit_rate_limit(parsed):
                result = "error"
                body = wire.build_error_response(
                    "LIMIT", "rate limit exceeded for " + parsed.service_key)
                _end_span_once(tracing.RejectedError())
                self._send_unary_resp(conn, f, conn_lock, body)
                return
            with self._lock:
                h = self._handlers.get(parsed.service_key + "#" + parsed.method_name)
            if h is None:
                result = "error"
                body = wire.build_error_response(
                    "BAD_REQUEST", f"no method {parsed.method_name} on {parsed.service_key}")
                _end_span_once(tracing.RejectedError())
                self._send_unary_resp(conn, f, conn_lock, body)
                return
            result = "success"
            # 跑 handler，带超时。handler 完成收正常响应；超时回 TIMEOUT。
            # inflight 在内层线程真正结束时释放（含超时后 handler 仍跑完的情况）。
            box = {}  # {"value":..} 或 {"err":..}
            done = threading.Event()
            call_ctx = self._call_context(f, parsed, principal)
            call_ctx.span_id = span_id

            def _run():
                try:
                    with call_context.use(call_ctx):
                        box["value"] = h.handle_with_context(
                            call_ctx, parsed.param_types, parsed.param_bytes)
                except Exception as e:
                    box["err"] = e
                    span_error[0] = e
                    self._log("warn", "rpc handler panic", requestId=f.request_id,
                              panic=str(e))
                finally:
                    _release_once()  # handler 真正结束（含超时后跑完）才释放 inflight
                    _end_span_once(span_error[0])
                done.set()

            worker = threading.Thread(target=_run, daemon=True)
            handler_started = True
            worker.start()
            timed_out = False
            if self._handler_timeout > 0:
                timed_out = not done.wait(self._handler_timeout)
            else:
                done.wait()
            if timed_out:
                result = "error"
                # handler 仍在运行：span 由它结束时收尾，这里先把超时写入失败原因。
                if span_error[0] is None:
                    span_error[0] = tracing.HandlerTimeoutError()
                self._log("warn", "rpc handler timeout", service=svc, method=mth,
                          timeout=self._handler_timeout)
                body = wire.build_error_response(
                    "TIMEOUT", f"handler timeout after {self._handler_timeout}s")
            elif "err" in box:
                result = "error"
                body = wire.build_error_response("UNKNOWN", str(box["err"]))
            else:
                body, encoded = self._encode_unary_response(
                    box.get("value"), f.request_id)
                if not encoded:
                    result = "error"
            self._send_unary_resp(conn, f, conn_lock, body)
        finally:
            metrics.server_request_done(svc, mth, result, start)
            metrics.server_request_end()
            # 兜底：仅早退路径（未进内层线程）在此释放；进入内层线程的由 _run 的 finally 释放。
            if not handler_started:
                _release_once()
                _end_span_once(
                    None if result == "success" else tracing.RejectedError())

    def _handle_stream_open(self, conn, f, conn_lock, bidi_streams, bidi_lock, stream_senders):
        if f.serialize_type != frame.SERIALIZE_PROTOBUF:
            self._log("warn", "rpc reject: unsupported serializeType",
                      requestId=f.request_id, streamId=f.stream_id,
                      serializeType=f.serialize_type)
            self._trace_stream_rejected(
                f, None, None, "SERIALIZE",
                "provider does not accept " + _serialize_type_name(f.serialize_type))
            sender = self._make_sender(conn, f, conn_lock)
            sender.error("SERIALIZE: provider does not accept " +
                         _serialize_type_name(f.serialize_type))
            return
        if self._draining:
            self._log("warn", "rpc reject: draining", requestId=f.request_id,
                      streamId=f.stream_id)
            self._trace_stream_rejected(f, None, None, "NETWORK", "server draining")
            sender = self._make_sender(conn, f, conn_lock)
            sender.error("NETWORK: server draining")
            return
        if not self._acquire_inflight():
            self._log("warn", "rpc reject: inflight full", requestId=f.request_id,
                      streamId=f.stream_id, inflight=self.inflight())
            self._trace_stream_rejected(f, None, None, "LIMIT", "server busy")
            sender = self._make_sender(conn, f, conn_lock)
            sender.error("LIMIT: server busy")
            return
        # 流从 STREAM_OPEN 起占用一个全局在途名额，直到 handler 结束才归还；
        # 服务/方法级额度按需求配置叠加，早退路径在 finally 统一归还。
        released = [False]
        limit_release = [None]

        def _release_stream():
            if released[0]:
                return
            released[0] = True
            if limit_release[0] is not None:
                limit_release[0]()
            self._release_inflight()

        transferred = [False]
        try:
            try:
                parsed = wire.parse_request(f.body)
            except Exception as e:
                self._trace_stream_rejected(f, None, None, "BAD_REQUEST",
                                            "parse request: " + str(e))
                sender = self._make_sender(conn, f, conn_lock)
                sender.error("BAD_REQUEST: parse request: " + str(e))
                return
            key = parsed.service_key + "#" + parsed.method_name
            principal, code, message = self._authorize(f, parsed)
            if code:
                self._log("warn", "rpc auth rejected", service=parsed.service_key,
                          method=parsed.method_name, requestId=f.request_id, code=code)
                self._trace_stream_rejected(f, parsed.service_key, parsed.method_name,
                                            code, message)
                sender = self._make_sender(conn, f, conn_lock)
                sender.error(code + ": " + message)
                return
            scope, release, admitted = self._admit_inflight_limits(
                parsed.service_key, parsed.method_name)
            if not admitted:
                self._log("warn", "rpc reject: inflight limit full",
                          service=parsed.service_key, method=parsed.method_name,
                          scope=scope, requestId=f.request_id)
                self._trace_stream_rejected(f, parsed.service_key, parsed.method_name,
                                            "LIMIT", "server busy")
                sender = self._make_sender(conn, f, conn_lock)
                sender.error("LIMIT: server busy")
                return
            limit_release[0] = release
            if not self._admit_rate_limit(parsed):
                self._trace_stream_rejected(f, parsed.service_key, parsed.method_name,
                                            "LIMIT",
                                            "rate limited for " + parsed.service_key)
                sender = self._make_sender(conn, f, conn_lock)
                sender.error("LIMIT: rate limited for " + parsed.service_key)
                return
            with self._lock:
                bidi_h = self._bidi_handlers.get(key)
                stream_h = self._stream_handlers.get(key)
            if bidi_h is not None:
                self._run_bidi(conn, f, conn_lock, bidi_streams, bidi_lock, parsed,
                               bidi_h, principal, _release_stream)
                transferred[0] = True
                return
            if stream_h is not None:
                sender = self._make_sender(conn, f, conn_lock)
                span, trace_id, span_id = self._start_stream_span(
                    f, parsed.service_key, parsed.method_name)
                try:
                    ex = self._get_executor()
                    # 先登记再提交：紧随 STREAM_OPEN 到达的 STREAM_RST 一定能命中。
                    stream_senders.register(f.stream_id, sender)
                    ex.submit(self._run_server_stream, conn, f, conn_lock, parsed,
                              stream_h, principal, _release_stream, sender, stream_senders,
                              span, trace_id, span_id)
                    transferred[0] = True
                except RuntimeError:
                    stream_senders.unregister(f.stream_id, sender)
                    self._end_stream_span(span, sender,
                                          StreamClosedError("server shutting down"))
                    sender.error("NETWORK: server shutting down")
                return
            self._trace_stream_rejected(f, parsed.service_key, parsed.method_name,
                                        "BAD_REQUEST",
                                        "no method " + parsed.method_name +
                                        " on " + parsed.service_key)
            sender = self._make_sender(conn, f, conn_lock)
            sender.error("BAD_REQUEST: no method " + parsed.method_name +
                         " on " + parsed.service_key)
        finally:
            if not transferred[0]:
                _release_stream()

    def _make_sender(self, conn, f, conn_lock):
        return StreamSender(conn, f.stream_id, f.request_id,
                            f.consistency_level, conn_lock, self._encode)

    def _call_context(self, f, parsed, principal=""):
        """由入站帧构造 handler 可见的调用上下文。

        认证通过时 caller 用可信 principal 覆盖，避免 handler 读到调用方自报的身份。
        """
        ctx = call_context.CallContext.from_attachments(f.attachments)
        if principal:
            ctx.caller = principal
        ctx.service_key = parsed.service_key
        ctx.method_name = parsed.method_name
        return ctx

    def _run_server_stream(self, conn, f, conn_lock, parsed, stream_h, principal="",
                           release=None, sender=None, stream_senders=None,
                           span=None, trace_id="", span_id=""):
        sender = sender or self._make_sender(conn, f, conn_lock)
        ctx = self._call_context(f, parsed, principal)
        if trace_id:
            ctx.trace_id = trace_id
        if span_id:
            ctx.span_id = span_id
        failure = None
        start = time.time()
        metrics.server_request_start()
        result = "success"
        try:
            try:
                with call_context.use(ctx):
                    handler_with_context = getattr(stream_h, "handle_with_context", None)
                    if handler_with_context is not None:
                        handler_with_context(ctx, parsed.param_types, parsed.param_bytes, sender)
                    else:
                        stream_h.handle(parsed.param_types, parsed.param_bytes, sender)
            except StreamClosedError as e:
                result = "error"
                failure = e
            except Exception as e:
                result = "error"
                failure = e
                self._log("warn", "rpc stream handler failed",
                          service=parsed.service_key, method=parsed.method_name,
                          error=str(e))
                sender.error(e)
            else:
                sender.close()
        finally:
            if stream_senders is not None:
                stream_senders.unregister(f.stream_id, sender)
            metrics.server_request_done(parsed.service_key, parsed.method_name,
                                         result, start)
            metrics.server_request_end()
            # 客户端取消/断连时 sender 已置 cancelled，Span 用取消原因收尾。
            cancel_err = (StreamClosedError("client cancelled stream")
                          if sender.is_cancelled() else None)
            self._end_stream_span(span, sender, failure or cancel_err)
            if release is not None:
                release()

    def _run_bidi(self, conn, f, conn_lock, bidi_streams, bidi_lock, parsed, bidi_h,
                  principal="", release=None):
        recv = BidiReceiver(bidi_h.new_client_message, self._bidi_recv_queue,
                            self._bidi_recv_buffer_bytes)
        sender = self._make_sender(conn, f, conn_lock)
        recv._bind_sender(sender)
        with bidi_lock:
            bidi_streams[f.stream_id] = recv
        ctx = self._call_context(f, parsed, principal)
        # 一条流一个 Span：STREAM_OPEN 时开启，CLOSE/RST/取消/断连时结束。
        span, trace_id, span_id = self._start_stream_span(
            f, parsed.service_key, parsed.method_name)
        ctx.trace_id = trace_id
        ctx.span_id = span_id
        start = time.time()
        metrics.server_request_start()
        result_box = ["success"]
        failure_box = [None]

        def _worker():
            try:
                with call_context.use(ctx):
                    handler_with_context = getattr(bidi_h, "handle_with_context", None)
                    if handler_with_context is not None:
                        handler_with_context(ctx, recv, sender)
                    else:
                        bidi_h.handle(recv, sender)
            except StreamClosedError as e:
                result_box[0] = "error"
                failure_box[0] = e
            except Exception as e:
                result_box[0] = "error"
                failure_box[0] = e
                try:
                    sender.error(e)
                except Exception:
                    pass
            else:
                # 正常返回或 client CloseSend 后都要回 STREAM_CLOSE，客户端才能立即
                # 结束流；被 RST 取消时 sender 已标记 cancelled，close 自身是空操作。
                sender.close()
            finally:
                with bidi_lock:
                    bidi_streams.pop(f.stream_id, None)
                recv._close()
                metrics.server_request_done(parsed.service_key,
                                             parsed.method_name, result_box[0], start)
                metrics.server_request_end()
                cancel_err = (StreamClosedError("client cancelled stream")
                              if sender.is_cancelled() else None)
                self._end_stream_span(span, sender, failure_box[0] or cancel_err)
                if release is not None:
                    release()

        threading.Thread(target=_worker, daemon=True).start()

    def _deliver_bidi_data(self, f, bidi_streams, bidi_lock):
        with bidi_lock:
            recv = bidi_streams.get(f.stream_id)
        if recv is None:
            return
        try:
            msg = recv._new_msg()
            msg.ParseFromString(f.body)
        except Exception:
            return
        delivered = recv._deliver(msg, len(f.body))
        if delivered == PUT_ACCEPTED:
            return
        if delivered == PUT_BUFFER_FULL:
            log_msg = "rpc bidi receive buffer full"
            reason = "LIMIT: bidi receive buffer full"
        else:
            log_msg = "rpc bidi receive queue full"
            reason = "LIMIT: bidi receive queue full"
        if not recv._fail(StreamClosedError(reason)):
            return
        reset_frame = recv._claim_reset(reason)
        with bidi_lock:
            if bidi_streams.get(f.stream_id) is recv:
                bidi_streams.pop(f.stream_id, None)
        self._log("warn", log_msg,
                  streamId=f.stream_id, queueSize=self._bidi_recv_queue,
                  bufferBytes=self._bidi_recv_buffer_bytes)
        if reset_frame is not None:
            threading.Thread(
                target=recv._reset_sender,
                args=(reset_frame,), daemon=True).start()

    def _close_bidi_recv(self, f, bidi_streams, bidi_lock):
        with bidi_lock:
            recv = bidi_streams.get(f.stream_id)
        if recv is None:
            return
        recv._close()

    def _cancel_bidi(self, f, bidi_streams, bidi_lock, reason):
        """客户端 RST：摘掉 bidi 接收方并让 recv() 抛出取消原因。"""
        with bidi_lock:
            recv = bidi_streams.pop(f.stream_id, None)
        if recv is None:
            return False
        recv._fail(StreamCancelledError(reason))
        recv._cancel_sender()
        return True
