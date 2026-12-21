import { isoNow } from './time.ts';

/** Structured JSON-lines logger (one object per line on stdout/stderr), as log collectors expect. */

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';
export type LogFields = Record<string, unknown>;

export interface Logger {
  debug(msg: string, fields?: LogFields): void;
  info(msg: string, fields?: LogFields): void;
  warn(msg: string, fields?: LogFields): void;
  error(msg: string, fields?: LogFields): void;
  /** A logger that adds `fields` to every entry (e.g. requestId). */
  child(fields: LogFields): Logger;
}

const ORDER: Record<LogLevel, number> = { debug: 10, info: 20, warn: 30, error: 40 };

export interface LoggerOptions {
  level?: LogLevel;
  fields?: LogFields;
  /** Output sink; defaults to console (warn/error to stderr). */
  write?: (level: LogLevel, line: string) => void;
}

const defaultWrite = (level: LogLevel, line: string) => (ORDER[level] >= ORDER.warn ? console.error(line) : console.log(line));

export function parseLevel(raw: string | undefined, fallback: LogLevel = 'info'): LogLevel {
  return raw !== undefined && Object.hasOwn(ORDER, raw) ? (raw as LogLevel) : fallback;
}

export function createLogger({ level = 'info', fields = {}, write = defaultWrite }: LoggerOptions = {}): Logger {
  const emit = (entryLevel: LogLevel, msg: string, extra: LogFields = {}) => {
    if (ORDER[entryLevel] < ORDER[level]) return;
    write(entryLevel, JSON.stringify({ time: isoNow(), level: entryLevel, msg, ...fields, ...extra }, replacer));
  };
  return {
    debug: (msg, extra) => emit('debug', msg, extra),
    info: (msg, extra) => emit('info', msg, extra),
    warn: (msg, extra) => emit('warn', msg, extra),
    error: (msg, extra) => emit('error', msg, extra),
    child: (more) => createLogger({ level, write, fields: { ...fields, ...more } }),
  };
}

/** Errors serialise to name/message/stack/cause instead of `{}`. */
function replacer(_key: string, value: unknown): unknown {
  if (Error.isError(value)) {
    const { name, message, stack, cause } = value as Error;
    return { name, message, stack, ...(cause !== undefined && { cause }), ...(value as object) };
  }
  if (typeof value === 'bigint') return value.toString();
  return value;
}

/** Discards everything; handy in tests. */
export const silentLogger: Logger = createLogger({ write: () => {} });
