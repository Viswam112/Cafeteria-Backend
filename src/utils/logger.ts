import { pino, type Logger, type LoggerOptions } from 'pino';

export type { Logger };

/** Paths that must never reach the logs. */
const REDACT_PATHS = [
  'password',
  '*.password',
  'token',
  '*.token',
  'secret',
  '*.secret',
  'authorization',
  '*.authorization',
  'req.headers.authorization',
  'req.headers.cookie',
  'req.headers["sec-websocket-protocol"]',
  'res.headers["set-cookie"]',
  'MQTT_PASSWORD',
  'API_AUTH_SECRET',
  'DATABASE_URL',
  '*.connectionString',
];

/** Removes credentials from a URL (user:pass@) and sensitive query parameters. */
export function sanitizeUrl(input: string): string {
  try {
    const hasScheme = /^[a-z][a-z0-9+.-]*:\/\//i.test(input);
    const url = new URL(input, hasScheme ? undefined : 'http://placeholder');
    if (url.username) url.username = '***';
    if (url.password) url.password = '***';
    for (const key of [...url.searchParams.keys()]) {
      if (/token|secret|password|key|auth/i.test(key)) url.searchParams.set(key, '***');
    }
    return hasScheme ? url.toString() : `${url.pathname}${url.search}`;
  } catch {
    return input.replace(/\/\/[^@/]*@/, '//***:***@').replace(/([?&](token|password|secret)=)[^&]*/gi, '$1***');
  }
}

export interface CreateLoggerOptions {
  level: string;
  pretty?: boolean;
  name?: string;
}

export function createLogger(opts: CreateLoggerOptions): Logger {
  const options: LoggerOptions = {
    name: opts.name ?? 'mqtt-postgres-server',
    level: opts.level,
    redact: { paths: REDACT_PATHS, censor: '[REDACTED]' },
    timestamp: pino.stdTimeFunctions.isoTime,
    formatters: {
      level: (label) => ({ level: label }),
    },
    serializers: {
      err: pino.stdSerializers.err,
      error: pino.stdSerializers.err,
      req: (req: { method?: string; url?: string; id?: string; ip?: string }) => ({
        id: req.id,
        method: req.method,
        url: req.url ? sanitizeUrl(req.url) : req.url,
        ip: req.ip,
      }),
    },
  };
  if (opts.pretty) {
    return pino({
      ...options,
      transport: { target: 'pino-pretty', options: { colorize: true, translateTime: 'SYS:standard' } },
    });
  }
  return pino(options);
}
