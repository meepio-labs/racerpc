"""Frame codec：与 Java DefaultFrameCodec / Go frame 逐字节一致。

布局（大端，34B 头）：
  magic(4) | version(1) | frameType(1) | serializeType(1) | compressType(1)
  | consistencyLevel(1) | reserved(1) | streamId(4) | requestId(8)
  | sequence(4) | bodyLength(4) | attachLength(4)
  | body | attachments
magic = 0x52414345 (ASCII "RACE")。
"""
import gzip
import struct
import zlib

MAGIC = 0x52414345
VERSION = 1
HEADER_LENGTH = 34

# 帧长度上限，与 Java ProtocolConstants 保持一致。
# bodyLength / attachLength 来自对端，属于不可信输入：超限必须在解析完头部后立刻拒绝并关闭连接，
# 否则对端声明一个超大长度再持续发送数据，就能把读缓冲撑到内存耗尽。
MAX_BODY_LENGTH = 10 * 1024 * 1024
MAX_ATTACH_LENGTH = 64 * 1024
MAX_FRAME_LENGTH = HEADER_LENGTH + MAX_BODY_LENGTH + MAX_ATTACH_LENGTH

# STREAM_RST 附件超限时替换后的固定错误串，与 Java / Go / Node 一致。
RST_MESSAGE_TOO_LONG = "error message exceeds RACE attachment limit"


def reset_attachments(code, message):
    """构造 STREAM_RST 的附件（errorCode + error）。

    RST 是流终止的唯一信号：附件编码失败会让客户端一直等流结束。业务异常消息不可控，
    超限时替换为固定短串，保证返回的附件一定能编码发出。
    """
    code = _normalize_reset_code(code)
    if not isinstance(message, str):
        message = str(message)
    try:
        message.encode("utf-8")
    except UnicodeEncodeError:
        # 异常消息里可能带代理字符，替换后才能进入帧编码。
        message = message.encode("utf-8", "replace").decode("utf-8")
    attachments = {"errorCode": code, "error": message}
    if len(_encode_attachments(attachments)) <= MAX_ATTACH_LENGTH:
        return attachments
    attachments["error"] = RST_MESSAGE_TOO_LONG
    if len(_encode_attachments(attachments)) > MAX_ATTACH_LENGTH:
        # errorCode 也异常超长时退回 UNKNOWN，优先保证 RST 可传输。
        attachments["errorCode"] = "UNKNOWN"
    return attachments


def _normalize_reset_code(code):
    """只接受协议内的错误码形状（大写字母、数字、下划线），其余归为 UNKNOWN。"""
    if not code or not isinstance(code, str) or len(code) > 32:
        return "UNKNOWN"
    if not "A" <= code[0] <= "Z":
        return "UNKNOWN"
    for ch in code:
        if not ("A" <= ch <= "Z" or "0" <= ch <= "9" or ch == "_"):
            return "UNKNOWN"
    return code


# FrameType 与 Java FrameType 一致
FRAME_REQUEST = 1
FRAME_RESPONSE = 2
FRAME_STREAM_OPEN = 3
FRAME_STREAM_DATA = 4
FRAME_STREAM_CLOSE = 5
FRAME_STREAM_RST = 6
FRAME_HEARTBEAT_PING = 7
FRAME_HEARTBEAT_PONG = 8

# 序列化算法，与 Java SerializeType / Go frame.SerializeType 一致。
SERIALIZE_PROTOBUF = 1
SERIALIZE_HESSIAN2 = 2
SERIALIZE_JSON = 3

# 压缩算法。GZIP 作用于 body，attachments 始终明文；SNAPPY 保留但未实现。
COMPRESS_NONE = 0
COMPRESS_GZIP = 1
COMPRESS_SNAPPY = 2
DEFAULT_COMPRESS_MIN_BYTES = 1024

CONSISTENCY_AP = 1


class Frame:
    __slots__ = ("version", "frame_type", "serialize_type", "compress_type",
                 "consistency_level", "stream_id", "request_id", "sequence",
                 "body", "attachments")

    def __init__(self, frame_type=FRAME_REQUEST, serialize_type=SERIALIZE_PROTOBUF,
                 consistency_level=CONSISTENCY_AP, stream_id=0, request_id=0,
                 sequence=0, body=b"", attachments=None, version=VERSION,
                 compress_type=0):
        self.version = version
        self.frame_type = frame_type
        self.serialize_type = serialize_type
        self.compress_type = compress_type
        self.consistency_level = consistency_level
        self.stream_id = stream_id
        self.request_id = request_id
        self.sequence = sequence
        self.body = body or b""
        self.attachments = attachments or {}

    def __repr__(self):
        return (f"Frame(type={self.frame_type}, req={self.request_id}, "
                f"bodyLen={len(self.body)})")


def encode(frame: Frame, compress_type=COMPRESS_NONE,
           min_bytes=DEFAULT_COMPRESS_MIN_BYTES) -> bytes:
    """编码一帧。compress_type 是出站策略，Frame.compress_type 是显式标记。

    压缩只作用于 body；压缩无收益或超过 MAX_BODY_LENGTH 时回退 NONE。
    attachments 始终明文，接收方无需解压即可读取路由与追踪字段。
    """
    body = frame.body or b""
    if frame.version != VERSION:
        raise UnsupportedHeaderError(f"unsupported version {frame.version}")
    if len(body) > MAX_BODY_LENGTH:
        raise FrameTooLargeError(
            f"bodyLength {len(body)} exceeds limit {MAX_BODY_LENGTH}")
    wire_compress = _negotiate_compression(
        frame.compress_type, compress_type, len(body), min_bytes)
    if wire_compress == COMPRESS_GZIP:
        compressed = gzip.compress(body, mtime=0)
        if len(compressed) < len(body) and len(compressed) <= MAX_BODY_LENGTH:
            body = compressed
        else:
            # 压缩无收益或压缩后越界，头部必须与实际 body 保持一致。
            wire_compress = COMPRESS_NONE
    attach_bytes = _encode_attachments(frame.attachments)
    if len(attach_bytes) > MAX_ATTACH_LENGTH:
        raise FrameTooLargeError(
            f"attachLength {len(attach_bytes)} exceeds limit {MAX_ATTACH_LENGTH}")
    header = struct.pack(
        ">IBBBBBBIQiII",
        MAGIC,
        frame.version,
        frame.frame_type,
        frame.serialize_type,
        wire_compress,
        frame.consistency_level,
        0,  # reserved
        frame.stream_id & 0xFFFFFFFF,
        frame.request_id & 0xFFFFFFFFFFFFFFFF,
        frame.sequence & 0xFFFFFFFF,
        len(body),
        len(attach_bytes),
    )
    return header + body + attach_bytes


class ShortReadError(Exception):
    """字节不足以构成一个完整帧（半包）。"""


class MagicMismatchError(Exception):
    """magic 不匹配，连接应关闭以重置帧边界。"""


class FrameTooLargeError(Exception):
    """头部声明的长度超过上限，连接应关闭。"""


class UnsupportedHeaderError(Exception):
    """头字段取值超出 v1 定义范围（版本、压缩算法），连接应关闭。"""


class CompressionError(Exception):
    """压缩正文损坏或无法解压，连接应关闭。"""


def _negotiate_compression(frame_type, configured_type, body_len, min_bytes):
    """返回真正写入头部的压缩类型；非法或未实现的算法直接拒绝。"""
    if frame_type == COMPRESS_SNAPPY or configured_type == COMPRESS_SNAPPY:
        raise UnsupportedHeaderError("unsupported compressType 2 (SNAPPY reserved but not implemented)")
    if frame_type not in (COMPRESS_NONE, COMPRESS_GZIP):
        raise UnsupportedHeaderError(f"unsupported compressType {frame_type}")
    if configured_type not in (COMPRESS_NONE, COMPRESS_GZIP):
        raise UnsupportedHeaderError(f"unsupported configured compressType {configured_type}")
    if frame_type == COMPRESS_GZIP:
        return COMPRESS_GZIP
    if min_bytes < 0:
        min_bytes = DEFAULT_COMPRESS_MIN_BYTES
    if configured_type == COMPRESS_GZIP and body_len > 0 and body_len >= min_bytes:
        return COMPRESS_GZIP
    return COMPRESS_NONE


def decode(buf: bytes):
    """从 buf 解码一个完整帧。返回 (Frame, consumed_bytes)。

    半包抛 ShortReadError；magic 不匹配抛 MagicMismatchError；
    头部声明长度超限抛 FrameTooLargeError；版本或压缩算法不受支持抛 UnsupportedHeaderError。
    buf 接受 bytes 与 bytearray。所有长度判断都在创建 memoryview 之前完成，
    避免异常路径残留导出视图，导致调用方无法继续扩容读缓冲。
    """
    if len(buf) < HEADER_LENGTH:
        raise ShortReadError()
    magic = struct.unpack_from(">I", buf, 0)[0]
    if magic != MAGIC:
        raise MagicMismatchError(f"expected 0x{MAGIC:x} got 0x{magic:x}")
    (_magic, version, frame_type, serialize_type, compress_type,
     consistency_level, _reserved, stream_id, request_id, sequence,
     body_len, attach_len) = struct.unpack_from(">IBBBBBBIqiII", buf, 0)
    if version != VERSION:
        raise UnsupportedHeaderError(f"unsupported version {version}")
    if compress_type == COMPRESS_SNAPPY:
        raise UnsupportedHeaderError(
            "unsupported compressType 2 (SNAPPY reserved but not implemented)")
    if compress_type not in (COMPRESS_NONE, COMPRESS_GZIP):
        raise UnsupportedHeaderError(f"unsupported compressType {compress_type}")
    if body_len > MAX_BODY_LENGTH:
        raise FrameTooLargeError(
            f"bodyLength {body_len} exceeds limit {MAX_BODY_LENGTH}")
    if attach_len > MAX_ATTACH_LENGTH:
        raise FrameTooLargeError(
            f"attachLength {attach_len} exceeds limit {MAX_ATTACH_LENGTH}")
    total = HEADER_LENGTH + body_len + attach_len
    if len(buf) < total:
        raise ShortReadError()
    # 视图只在这一次切片里存活，返回前释放，避免调用方的 bytearray 被长期导出。
    view = memoryview(buf)
    try:
        body = view[HEADER_LENGTH:HEADER_LENGTH + body_len].tobytes()
        attach_bytes = view[HEADER_LENGTH + body_len:total].tobytes()
    finally:
        view.release()
    if compress_type == COMPRESS_GZIP:
        body = _gunzip_limited(body, MAX_BODY_LENGTH)
    attachments = _decode_attachments(attach_bytes)
    f = Frame(
        version=version,
        frame_type=frame_type,
        serialize_type=serialize_type,
        compress_type=compress_type,
        consistency_level=consistency_level,
        stream_id=stream_id,
        request_id=request_id,
        sequence=sequence,
        body=body,
        attachments=attachments,
    )
    return f, total


def _gunzip_limited(data, max_bytes):
    """流式解压并限制输出，避免高度可压缩正文在解压时撑爆内存。"""
    if not data:
        raise CompressionError("empty body marked as GZIP")
    try:
        dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
        out = dec.decompress(data, max_bytes + 1)
        if len(out) > max_bytes or dec.unconsumed_tail:
            raise FrameTooLargeError(
                f"decompressedBodyLength exceeds limit {max_bytes}")
        out += dec.flush()
        if len(out) > max_bytes:
            raise FrameTooLargeError(
                f"decompressedBodyLength exceeds limit {max_bytes}")
        if not dec.eof or dec.unused_data:
            raise CompressionError("invalid gzip body")
        return out
    except (FrameTooLargeError, CompressionError):
        raise
    except (OSError, zlib.error) as e:
        raise CompressionError(f"invalid gzip body: {e}") from e


def _encode_attachments(m):
    if not m:
        return b""
    out = struct.pack(">H", len(m))
    for k, v in m.items():
        kb = k.encode("utf-8")
        vb = (v or "").encode("utf-8")
        out += struct.pack(">H", len(kb)) + kb
        out += struct.pack(">I", len(vb)) + vb
    return out


def _decode_attachments(b):
    m = {}
    if not b:
        return m
    b = memoryview(b)
    if len(b) < 2:
        return m
    count = struct.unpack_from(">H", b, 0)[0]
    off = 2
    for _ in range(count):
        if off + 2 > len(b):
            break
        klen = struct.unpack_from(">H", b, off)[0]
        off += 2
        k = bytes(b[off:off + klen]).decode("utf-8")
        off += klen
        if off + 4 > len(b):
            break
        vlen = struct.unpack_from(">I", b, off)[0]
        off += 4
        v = bytes(b[off:off + vlen]).decode("utf-8")
        off += vlen
        m[k] = v
    return m
