'use strict';

const LEVELS = {
  debug: 10,
  info: 20,
  warn: 30,
  warning: 30,
  error: 40,
  off: 100,
  none: 100,
  silent: 100,
};

function normalizeLevel(value) {
  return LEVELS[String(value || '').trim().toLowerCase()] ?? LEVELS.warn;
}

/**
 * Create fn(level, msg, fields) that writes one JSON object per line.
 * The default threshold is warn. RACERPC_LOG_LEVEL=info includes connection
 * success and lifecycle events, and off disables the built-in logger.
 */
function createLogger(opts) {
  opts = opts || {};
  const threshold = normalizeLevel(opts.level ?? process.env.RACERPC_LOG_LEVEL ?? 'warn');
  const stream = opts.stream || process.stderr;
  return function log(level, msg, fields) {
    const numeric = normalizeLevel(level);
    if (numeric < threshold || threshold >= LEVELS.off) return;
    const record = Object.assign({}, fields || {}, {
      ts: new Date().toISOString(),
      level: String(level || '').toLowerCase() === 'warning' ? 'warn' : String(level || '').toLowerCase(),
      logger: 'racerpc',
      msg,
    });
    let line;
    try {
      line = JSON.stringify(record, (_key, value) => {
        if (value instanceof Error) {
          return { name: value.name, message: value.message };
        }
        return value;
      });
      stream.write(line + '\n');
    } catch (_) {
      // Logging must never interfere with RPC processing.
    }
  };
}

const defaultLogger = createLogger();

module.exports = {
  createLogger,
  defaultLogger,
};
