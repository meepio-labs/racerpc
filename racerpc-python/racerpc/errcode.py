"""跨语言 RPC 错误码定义。

错误码在线路层 RpcResponseWire.error_code 以大写下划线字符串传输，
四语言（Java/Go/Python/Node）必须保持一致。Java RpcErrorCode enum 为权威来源，
本表与之逐字对齐。新增码须同时改四端 + docs/error-codes.md 黄金清单。
"""

TIMEOUT = "TIMEOUT"
NO_PROVIDER = "NO_PROVIDER"
SERIALIZE = "SERIALIZE"
NETWORK = "NETWORK"
LIMIT = "LIMIT"
CIRCUIT = "CIRCUIT"
BAD_REQUEST = "BAD_REQUEST"
UNAUTHORIZED = "UNAUTHORIZED"
FORBIDDEN = "FORBIDDEN"
UNKNOWN = "UNKNOWN"

ALL = (
    TIMEOUT,
    NO_PROVIDER,
    SERIALIZE,
    NETWORK,
    LIMIT,
    CIRCUIT,
    BAD_REQUEST,
    UNAUTHORIZED,
    FORBIDDEN,
    UNKNOWN,
)

_VALID = frozenset(ALL)


def is_valid(code):
    return code in _VALID


def normalize(code):
    """非法码回落 UNKNOWN，防漂移。"""
    return code if is_valid(code) else UNKNOWN
