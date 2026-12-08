/**
 * Retry helpers with exponential backoff + full jitter, and classification of transient
 * database errors (connection loss, pool exhaustion, deadlocks, server restarts).
 */

export class AbortedError extends Error {
  constructor(message = 'Operation aborted') {
    super(message);
    this.name = 'AbortedError';
  }
}

export function computeBackoff(attempt: number, baseMs: number, maxMs: number, random: () => number = Math.random): number {
  const exp = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  // "Equal jitter": keeps at least half the delay so retries never hammer the database.
  return Math.round(exp / 2 + random() * (exp / 2));
}

export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(new AbortedError());
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new AbortedError());
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

export interface RetryOptions {
  baseMs: number;
  maxMs: number;
  /** Undefined => retry forever (until the error is not retryable or the signal aborts). */
  maxAttempts?: number;
  isRetryable: (err: unknown) => boolean;
  onRetry?: (err: unknown, attempt: number, delayMs: number) => void;
  signal?: AbortSignal;
}

/** Runs fn, retrying retryable failures. Resolves with the result and the number of attempts used. */
export async function retry<T>(fn: (attempt: number) => Promise<T>, opts: RetryOptions): Promise<{ value: T; attempts: number }> {
  let attempt = 0;
  for (;;) {
    attempt++;
    if (opts.signal?.aborted) throw new AbortedError();
    try {
      return { value: await fn(attempt), attempts: attempt };
    } catch (err) {
      if (!opts.isRetryable(err) || (opts.maxAttempts !== undefined && attempt >= opts.maxAttempts)) throw err;
      const delay = computeBackoff(attempt, opts.baseMs, opts.maxMs);
      opts.onRetry?.(err, attempt, delay);
      await sleep(delay, opts.signal);
    }
  }
}

// --------------------------------------------------------------------------- DB error classification

/** Prisma error codes that indicate a transient condition. */
const TRANSIENT_PRISMA_CODES = new Set([
  'P1001', // can't reach database server
  'P1002', // database server timed out
  'P1008', // operations timed out
  'P1011', // error opening a TLS connection
  'P1017', // server has closed the connection
  'P2024', // timed out fetching a connection from the pool (pool exhaustion)
  'P2028', // transaction API error (e.g. unable to start a transaction in time)
  'P2034', // write conflict / deadlock, retry the transaction
]);

/** PostgreSQL SQLSTATE codes (or classes) that are safe to retry. */
const TRANSIENT_SQLSTATE_PREFIXES = ['08', '53', '57P']; // connection exception, insufficient resources, operator intervention
const TRANSIENT_SQLSTATES = new Set(['40001', '40P01', '55P03', '58000', '58030']);

const TRANSIENT_NODE_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENOTFOUND',
  'EAI_AGAIN',
  'ECONNABORTED',
]);

const TRANSIENT_MESSAGE_PATTERNS = [
  /connection terminated/i,
  /connection (was )?(closed|reset|refused|lost)/i,
  /timeout exceeded when trying to connect/i,
  /can't reach database server/i,
  /server closed the connection/i,
  /too many (clients|connections)/i,
  /the database system is (starting up|shutting down|in recovery mode)/i,
  /terminating connection/i,
  /pool (is )?(full|exhausted|ended)?.*timed? ?out/i,
  /timed out fetching a new connection/i,
  /unable to start a transaction/i,
  /transaction already closed/i,
  /deadlock detected/i,
  /could not serialize access/i,
  /socket hang up/i,
  /ECONNREFUSED|ECONNRESET|ETIMEDOUT|EPIPE/,
];

function* errorChain(err: unknown): Generator<Record<string, unknown>> {
  const seen = new Set<unknown>();
  const stack: unknown[] = [err];
  while (stack.length) {
    const cur = stack.pop();
    if (!cur || typeof cur !== 'object' || seen.has(cur)) continue;
    seen.add(cur);
    const rec = cur as Record<string, unknown>;
    yield rec;
    stack.push(rec['cause']);
    if (Array.isArray(rec['errors'])) stack.push(...(rec['errors'] as unknown[]));
    if (rec['meta'] && typeof rec['meta'] === 'object') stack.push(rec['meta']);
    if (rec['originalError']) stack.push(rec['originalError']);
  }
}

export function isTransientDbError(err: unknown): boolean {
  for (const e of errorChain(err)) {
    const name = typeof e['name'] === 'string' ? e['name'] : '';
    if (name === 'PrismaClientInitializationError' || name === 'PrismaClientRustPanicError') return true;
    for (const key of ['code', 'errorCode', 'originalCode']) {
      const code = e[key];
      if (typeof code === 'string') {
        if (TRANSIENT_PRISMA_CODES.has(code) || TRANSIENT_NODE_CODES.has(code) || TRANSIENT_SQLSTATES.has(code)) return true;
        if (/^[0-9A-Z]{5}$/.test(code) && TRANSIENT_SQLSTATE_PREFIXES.some((p) => code.startsWith(p))) return true;
      }
    }
    const kind = e['kind'];
    if (typeof kind === 'string' && /connection|timeout|closed|socket|TooManyConnections|DatabaseNotReachable/i.test(kind)) {
      return true;
    }
    const message = typeof e['message'] === 'string' ? e['message'] : '';
    if (message && TRANSIENT_MESSAGE_PATTERNS.some((re) => re.test(message))) return true;
  }
  return false;
}

/** Short, credential-free description of an error for storage/logging. */
export function describeError(err: unknown, maxLength = 2_000): string {
  let text: string;
  if (err instanceof Error) {
    const code = (err as { code?: unknown }).code;
    let message = err.message;
    // Prisma messages embed a multi-line source code frame; keep only the database error line.
    if (err.name.startsWith('PrismaClient') && message.includes('\n')) {
      const lines = message.split('\n').map((l) => l.trim()).filter(Boolean);
      message = lines.find((l) => /^Database error|^Error|^Can't reach|^Timed out/i.test(l)) ?? lines[lines.length - 1] ?? message;
    }
    text = `${err.name}${typeof code === 'string' ? ` [${code}]` : ''}: ${message}`;
  } else {
    text = String(err);
  }
  text = text.replace(/postgres(ql)?:\/\/[^\s'"]+/gi, 'postgresql://***');
  return text.length > maxLength ? `${text.slice(0, maxLength)}…` : text;
}
