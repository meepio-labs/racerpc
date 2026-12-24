// Package rpclog provides the default structured logger used by RaceRPC Go
// clients and servers.
package rpclog

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// EnvLevel controls the default logger threshold.
const EnvLevel = "RACERPC_LOG_LEVEL"

// DefaultLogger writes structured text records to stderr. The default level is
// warn, so connection failures, protocol errors, handler panics, and overload
// decisions remain visible without enabling the high-volume info stream.
func DefaultLogger() *slog.Logger {
	return New(os.Stderr, os.Getenv(EnvLevel))
}

// New creates a text logger for the supplied level. Supported values are
// debug, info, warn/warning, error, and off. An empty or invalid value uses
// warn.
func New(writer io.Writer, rawLevel string) *slog.Logger {
	level, enabled := parseLevel(rawLevel)
	if writer == nil {
		writer = io.Discard
	}
	if !enabled {
		return slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return slog.New(slog.NewTextHandler(writer, &slog.HandlerOptions{Level: level}))
}

func parseLevel(raw string) (slog.Level, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, true
	case "info":
		return slog.LevelInfo, true
	case "", "warn", "warning":
		return slog.LevelWarn, true
	case "error":
		return slog.LevelError, true
	case "off", "none", "silent":
		return slog.LevelError, false
	default:
		return slog.LevelWarn, true
	}
}
