package rpclog

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestDefaultThresholdKeepsWarningsAndDropsInfo(t *testing.T) {
	var output bytes.Buffer
	logger := New(&output, "")
	logger.Info("connected")
	logger.Warn("dial failed", "addr", "127.0.0.1:1")

	line := output.String()
	if strings.Contains(line, "connected") {
		t.Fatalf("info record leaked through default warn threshold: %q", line)
	}
	if !strings.Contains(line, "dial failed") || !strings.Contains(line, "level=WARN") {
		t.Fatalf("warning record missing: %q", line)
	}
}

func TestLoggerLevelsAndOff(t *testing.T) {
	var output bytes.Buffer
	logger := New(&output, "error")
	logger.Warn("hidden")
	logger.Error("visible")
	if strings.Contains(output.String(), "hidden") || !strings.Contains(output.String(), "visible") {
		t.Fatalf("unexpected error threshold output: %q", output.String())
	}

	output.Reset()
	New(&output, "off").Error("hidden")
	if output.Len() != 0 {
		t.Fatalf("off logger emitted output: %q", output.String())
	}
}

func TestUnknownLevelFallsBackToWarn(t *testing.T) {
	level, enabled := parseLevel("verbose")
	if !enabled || level != slog.LevelWarn {
		t.Fatalf("unknown level = (%v, %v), want warn enabled", level, enabled)
	}
}
