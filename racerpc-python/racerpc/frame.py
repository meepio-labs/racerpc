"""Frame codec：与 Java DefaultFrameCodec / Go frame 逐字节一致。

布局（大端，34B 头）：
  magic(4) | version(1) | frameType(1) | serializeType(1) | compressType(1)
  | consistencyLevel(1) | reserved(1) | streamId(4) | requestId(8)
  | sequence(4) | bodyLength(4) | attachLength(4)
  | body | attachments
magic = 0x52414345 (ASCII "RACE")。
"""
import struct

MAGIC = 0x52414345
VERSION = 1
HEADER_LENGTH = 34

# 帧长度上限，与 Java ProtocolConstants 保持一致。
# bodyLength / attachLength 来自对端，属于不可信输入：超限必须在解析完头部后立刻拒绝并关闭连接，
# 否则对端声明一个超大长度再持续发送数据，就能把读缓冲撑到内存耗尽。
MAX_BODY_LENGTH = 10 * 1024 * 1024
MAX_ATTACH_LENGTH = 64 * 1024
MAX_FRAME_LENGTH = HEADER_LENGTH + MAX_BODY_LENGTH + MAX_ATTACH_LENGTH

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

# 压缩算法。v1 只定义 NONE：Java 侧 GZIP/SNAPPY 只有占位枚举，四端都没有实现压缩
# 与解压，收到非 NONE 必须在解码期拒绝，否则接收方会把压缩字节当明文反序列化。
COMPRESS_NONE = 0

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


def encode(frame: Frame) -> bytes:
    body = frame.body or b""
    attach_bytes = _encode_attachments(frame.attachments)
    header = struct.pack(
        ">IBBBBBBIQiII",
        MAGIC,
        frame.version,
        frame.frame_type,
        frame.serialize_type,
        frame.compress_type,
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
    if compress_type != COMPRESS_NONE:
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
