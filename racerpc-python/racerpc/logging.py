"""Structured default logging for the RaceRPC Python SDK."""
import datetime
import json
import os
import sys
import threading


_LEVELS = {
    "debug": 10,
    "info": 20,
    "warn": 30,
    "warning": 30,
    "error": 40,
    "off": 100,
    "none": 100,
    "silent": 100,
}
_LOCK = threading.Lock()


def _normalize_level(value):
    return _LEVELS.get(str(value or "").strip().lower(), 30)


class StructuredLogger:
    """Write one JSON object per line to stderr.

    The default threshold is WARN. Use RACERPC_LOG_LEVEL=info to include
    connection success and lifecycle events, or set it to off to disable the
    built-in logger.
    """

    def __init__(self, level=None, stream=None):
        selected = level
        if selected is None:
            selected = os.getenv("RACERPC_LOG_LEVEL", "warn")
        self.level = _normalize_level(selected)
        self.stream = stream if stream is not None else sys.stderr

    def log(self, level, msg, **fields):
        numeric = _normalize_level(level)
        if numeric < self.level or self.level >= _LEVELS["off"]:
            return
        record = dict(fields)
        record.update({
            "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(
                timespec="milliseconds").replace("+00:00", "Z"),
            "level": "warn" if str(level).lower() == "warning" else str(level).lower(),
            "logger": "racerpc",
            "msg": msg,
        })
        line = json.dumps(record, ensure_ascii=False, default=str, separators=(",", ":"))
        with _LOCK:
            try:
                self.stream.write(line + "\n")
                self.stream.flush()
            except Exception:
                # Logging must never interfere with RPC processing.
                pass


def default_logger():
    """Return a new logger configured from RACERPC_LOG_LEVEL."""
    return StructuredLogger()
