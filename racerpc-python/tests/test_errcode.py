"""错误码跨语言一致性测试：与 docs/error-codes.md 黄金清单 + Java RpcErrorCode 逐字对齐。"""
from racerpc import errcode, wire


GOLDEN = (
    "TIMEOUT", "NO_PROVIDER", "SERIALIZE", "NETWORK",
    "LIMIT", "CIRCUIT", "BAD_REQUEST", "UNAUTHORIZED", "FORBIDDEN", "UNKNOWN",
)


def test_all_matches_golden():
    assert errcode.ALL == GOLDEN, f"{errcode.ALL} != {GOLDEN}"


def test_no_duplicates():
    assert len(set(errcode.ALL)) == len(errcode.ALL), "duplicate error codes"


def test_is_valid():
    for c in errcode.ALL:
        assert errcode.is_valid(c), c
    assert not errcode.is_valid("NOT_A_CODE")
    assert not errcode.is_valid("")


def test_normalize_fallback():
    assert errcode.normalize("BOGUS") == errcode.UNKNOWN
    assert errcode.normalize("") == errcode.UNKNOWN
    for c in errcode.ALL:
        assert errcode.normalize(c) == c


def test_build_error_response_unknown_fallback():
    """未知码经 wire 写入须回落 UNKNOWN，防漂移。"""
    body = wire.build_error_response("BOGUS_CODE", "msg")
    parsed = wire.parse_response(body)
    assert parsed.has_error
    assert parsed.error_code == errcode.UNKNOWN


def test_build_error_response_valid_passthrough():
    parsed = wire.parse_response(
        wire.build_error_response(errcode.LIMIT, "busy"))
    assert parsed.error_code == errcode.LIMIT
