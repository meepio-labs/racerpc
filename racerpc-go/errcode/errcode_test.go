package errcode

import (
	"testing"
)

// 黄金清单：与 docs/error-codes.md 表格逐字一致，与 Java RpcErrorCode enum 逐字一致。
var golden = []string{
	"TIMEOUT", "NO_PROVIDER", "SERIALIZE", "NETWORK",
	"LIMIT", "CIRCUIT", "BAD_REQUEST", "UNAUTHORIZED", "FORBIDDEN", "UNKNOWN",
}

func TestAllMatchesGolden(t *testing.T) {
	if len(All) != len(golden) {
		t.Fatalf("All len=%d, golden=%d: %v vs %v", len(All), len(golden), All, golden)
	}
	for i, c := range golden {
		if All[i] != c {
			t.Fatalf("All[%d]=%q, golden=%q", i, All[i], c)
		}
	}
}

func TestNoDuplicates(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range All {
		if seen[c] {
			t.Fatalf("duplicate code: %s", c)
		}
		seen[c] = true
	}
}

func TestIsValid(t *testing.T) {
	for _, c := range All {
		if !IsValid(c) {
			t.Errorf("IsValid(%q)=false, want true", c)
		}
	}
	if IsValid("NOT_A_CODE") {
		t.Error("IsValid(unknown)=true, want false")
	}
	if IsValid("") {
		t.Error("IsValid('')=true, want false")
	}
}

func TestNormalizeFallback(t *testing.T) {
	if Normalize("BOGUS") != UNKNOWN {
		t.Errorf("Normalize(BOGUS)=%q, want %q", Normalize("BOGUS"), UNKNOWN)
	}
	if Normalize("") != UNKNOWN {
		t.Errorf("Normalize('')=%q, want %q", Normalize(""), UNKNOWN)
	}
	for _, c := range All {
		if Normalize(c) != c {
			t.Errorf("Normalize(%q)=%q, want identity", c, Normalize(c))
		}
	}
}
