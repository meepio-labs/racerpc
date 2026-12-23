package wire

import (
	"testing"

	"github.com/meepio-labs/racerpc/racerpc-go/errcode"
)

// 未知错误码必须回落 UNKNOWN，防漂移。
func TestBuildErrorResponseUnknownCodeFallback(t *testing.T) {
	body, err := BuildErrorResponse("BOGUS_CODE", "msg")
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	parsed, err := ParseResponse(body)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if !parsed.HasError {
		t.Fatal("expected hasError")
	}
	if parsed.ErrorCode != errcode.UNKNOWN {
		t.Fatalf("unknown code fell through as %q, want %q", parsed.ErrorCode, errcode.UNKNOWN)
	}
}

// 合法码原样写入。
func TestBuildErrorResponseValidCodePassthrough(t *testing.T) {
	for _, c := range errcode.All {
		body, _ := BuildErrorResponse(c, "m")
		parsed, _ := ParseResponse(body)
		if parsed.ErrorCode != c {
			t.Errorf("code %q round-tripped as %q", c, parsed.ErrorCode)
		}
	}
}
