import { z } from 'zod';

/**
 * Environment configuration. Validated once at startup: the process fails fast with a
 * readable list of problems if anything required is missing or malformed.
 */

const bool = (defaultValue: boolean) =>
  z
    .string()
    .trim()
    .toLowerCase()
    .optional()
    .transform((v, ctx) => {
      if (v === undefined || v === '') return defaultValue;
      if (['true', '1', 'yes', 'on'].includes(v)) return true;
      if (['false', '0', 'no', 'off'].includes(v)) return false;
      ctx.addIssue({ code: 'custom', message: `expected a boolean (true/false), got "${v}"` });
      return z.NEVER;
    });

const int = (defaultValue: number, min: number, max: number) =>
  z
    .string()
    .trim()
    .optional()
    .transform((v, ctx) => {
      if (v === undefined || v === '') return defaultValue;
      const n = Number(v);
      if (!Number.isInteger(n) || n < min || n > max) {
        ctx.addIssue({ code: 'custom', message: `expected an integer between ${min} and ${max}, got "${v}"` });
        return z.NEVER;
      }
      return n;
    });

const optionalString = z
  .string()
  .optional()
  .transform((v) => (v === undefined || v.trim() === '' ? undefined : v));

const csv = z
  .string()
  .optional()
  .transform((v) =>
    (v ?? '')
      .split(',')
      .map((s) => s.trim())
      .filter((s) => s.length > 0),
  );

const MQTT_URL_PROTOCOLS = ['mqtt:', 'mqtts:', 'ws:', 'wss:'] as const;

export const envSchema = z
  .object({
    NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
    HOST: z.string().default('0.0.0.0'),
    PORT: int(3000, 0, 65535),
    LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
    /** Log MQTT payload contents at debug level. Off by default: payloads may be sensitive. */
    LOG_PAYLOADS: bool(false),
    TRUST_PROXY: bool(false),

    // ---------------------------------------------------------------- database
    DATABASE_URL: z
      .string({ error: 'DATABASE_URL is required' })
      .min(1, 'DATABASE_URL is required')
      .refine((v) => /^postgres(ql)?:\/\//.test(v), 'DATABASE_URL must start with postgresql:// or postgres://'),
    DB_POOL_MAX: int(10, 1, 500),
    DB_POOL_CONNECTION_TIMEOUT_MS: int(10_000, 100, 600_000),
    DB_POOL_IDLE_TIMEOUT_MS: int(30_000, 1_000, 3_600_000),
    DB_STATEMENT_TIMEOUT_MS: int(30_000, 0, 3_600_000),

    // ---------------------------------------------------------------- MQTT
    MQTT_BROKER_URL: z
      .string({ error: 'MQTT_BROKER_URL is required' })
      .min(1, 'MQTT_BROKER_URL is required')
      .refine((v) => {
        try {
          return (MQTT_URL_PROTOCOLS as readonly string[]).includes(new URL(v).protocol);
        } catch {
          return false;
        }
      }, 'MQTT_BROKER_URL must be a URL using mqtt://, mqtts://, ws:// or wss://'),
    /** Optional override of the port in MQTT_BROKER_URL. */
    MQTT_PORT: int(0, 0, 65535),
    /** Optional override of the protocol in MQTT_BROKER_URL. */
    MQTT_PROTOCOL: z
      .enum(['mqtt', 'mqtts', 'ws', 'wss'])
      .optional()
      .or(z.literal('').transform(() => undefined)),
    MQTT_USERNAME: optionalString,
    MQTT_PASSWORD: optionalString,
    MQTT_CLIENT_ID: optionalString,
    MQTT_PROTOCOL_VERSION: z
      .enum(['3', '4', '5'])
      .default('4')
      .transform((v) => Number(v) as 3 | 4 | 5),
    MQTT_KEEPALIVE: int(60, 0, 65535),
    /** false => persistent session: the broker queues QoS>=1 messages while we are offline. */
    MQTT_CLEAN: bool(false),
    MQTT_SESSION_EXPIRY_SECONDS: int(86_400, 0, 4_294_967_295),
    MQTT_RECONNECT_PERIOD: int(5_000, 100, 3_600_000),
    MQTT_RECONNECT_MAX_PERIOD: int(60_000, 100, 3_600_000),
    MQTT_CONNECT_TIMEOUT: int(30_000, 1_000, 600_000),
    MQTT_QOS: z
      .enum(['0', '1', '2'])
      .default('1')
      .transform((v) => Number(v) as 0 | 1 | 2),
    /** Comma separated topic filters, each optionally suffixed with :qos (e.g. sensors/#:0). */
    MQTT_TOPICS: csv,
    MQTT_CA_FILE: optionalString,
    MQTT_CERT_FILE: optionalString,
    MQTT_KEY_FILE: optionalString,
    MQTT_REJECT_UNAUTHORIZED: bool(true),
    /** Permit unencrypted mqtt:// / ws:// to non-local brokers in production. */
    MQTT_ALLOW_INSECURE: bool(false),
    /**
     * When the broker is acknowledged (PUBACK/PUBREC):
     *  spool    - after the message is written to the local durable spool (fast, survives process crashes)
     *  database - after PostgreSQL commits the message (strongest, serial throughput)
     */
    MQTT_ACK_MODE: z.enum(['spool', 'database']).default('spool'),
    /** Optional prefixes that runtime-added subscriptions must start with. */
    MQTT_SUBSCRIPTION_ALLOWED_PREFIXES: csv,

    // ---------------------------------------------------------------- message processing
    /** Topic patterns with a {deviceId} placeholder, e.g. schoolkit/transport/{deviceId}/location */
    DEVICE_ID_TOPIC_PATTERNS: csv,
    /** Fixed device id per exact topic, e.g. BMS-TEST=Cafeteria_Counter_Status (for topics without an id level). */
    DEVICE_ID_TOPIC_MAP: csv.transform((entries, ctx) => {
      const map: Record<string, string> = {};
      for (const e of entries) {
        const i = e.lastIndexOf('=');
        if (i <= 0 || i === e.length - 1) {
          ctx.addIssue({ code: 'custom', message: `entry "${e}" must look like <topic>=<deviceId>` });
          return z.NEVER;
        }
        map[e.slice(0, i).trim()] = e.slice(i + 1).trim();
      }
      return map;
    }),
    DEVICE_ID_PAYLOAD_FIELDS: csv.transform((v) => (v.length ? v : ['deviceId', 'device_id', 'deviceID'])),
    DEVICE_ID_REGEX: z.string().default('^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    /**
     * auto    - unknown devices are registered and authorized automatically
     * manual  - unknown devices are registered as "discovered" but NOT authorized until an admin approves them
     * strict  - unknown devices are not registered at all; only devices created through the API are accepted
     */
    DEVICE_REGISTRATION_MODE: z.enum(['auto', 'manual', 'strict']).default('manual'),
    DEVICE_OFFLINE_AFTER_SECONDS: int(300, 10, 31_536_000),
    /** Counter queue readings above this are sensor glitches: ignored by the cafeteria dashboard API. */
    MAX_VALID_QUEUE: int(100, 1, 1_000_000),
    MESSAGE_ID_FIELDS: csv.transform((v) => (v.length ? v : ['messageId', 'message_id', 'msgId'])),
    MAX_PAYLOAD_BYTES: int(1_048_576, 1, 268_435_456),
    MAX_READINGS_PER_MESSAGE: int(500, 1, 100_000),
    /** Device timestamps further than this in the future are rejected as implausible. */
    MAX_CLOCK_SKEW_SECONDS: int(86_400, 0, 31_536_000),

    // ---------------------------------------------------------------- ingestion pipeline
    INGEST_QUEUE_MAX: int(10_000, 1, 10_000_000),
    INGEST_CONCURRENCY: int(4, 1, 256),
    INGEST_BATCH_SIZE: int(100, 1, 5_000),
    INGEST_BATCH_WAIT_MS: int(20, 0, 10_000),
    INGEST_RETRY_BASE_MS: int(500, 10, 60_000),
    INGEST_RETRY_MAX_MS: int(30_000, 100, 3_600_000),
    SPOOL_DIR: z.string().default('./data/spool'),
    /** fsync each spooled message (survives power loss, slower). Process crashes are covered without it. */
    SPOOL_FSYNC: bool(false),
    SPOOL_SEGMENT_MAX_ENTRIES: int(5_000, 1, 10_000_000),
    SHUTDOWN_TIMEOUT_MS: int(30_000, 1_000, 600_000),

    // ---------------------------------------------------------------- HTTP API / security
    API_AUTH_SECRET: z
      .string({ error: 'API_AUTH_SECRET is required' })
      .min(32, 'API_AUTH_SECRET must be at least 32 characters (use a long random value)'),
    JWT_ISSUER: z.string().default('mqtt-postgres-server'),
    JWT_AUDIENCE: z.string().default('mqtt-postgres-api'),
    /** Allow anyone to create a viewer account through POST /api/auth/register. */
    AUTH_REGISTRATION_ENABLED: bool(true),
    /** Lifetime of tokens issued by POST /api/auth/login, e.g. 30m, 12h, 7d. */
    AUTH_TOKEN_TTL: z
      .string()
      .trim()
      .default('12h')
      .refine((v) => /^\d+[smhd]$/.test(v), 'AUTH_TOKEN_TTL must look like 30m, 12h or 7d'),
    /** Login / registration attempts allowed per client IP per minute. */
    AUTH_RATE_LIMIT_MAX: int(20, 1, 1_000_000),
    CORS_ORIGINS: csv,
    RATE_LIMIT_MAX: int(300, 1, 1_000_000),
    RATE_LIMIT_WINDOW_MS: int(60_000, 1_000, 86_400_000),
    SWAGGER_ENABLED: z.string().optional(),
    STATS_TIMEZONE: z
      .string()
      .default('UTC')
      .refine((tz) => {
        try {
          new Intl.DateTimeFormat('en-US', { timeZone: tz });
          return true;
        } catch {
          return false;
        }
      }, 'STATS_TIMEZONE must be a valid IANA time zone, e.g. Asia/Kolkata'),

    // ---------------------------------------------------------------- WebSocket
    WS_MAX_CLIENTS: int(1_000, 1, 1_000_000),
    WS_HEARTBEAT_MS: int(30_000, 1_000, 600_000),
    WS_MAX_SUBSCRIPTIONS: int(100, 1, 10_000),
    WS_MAX_BUFFERED_BYTES: int(1_048_576, 1_024, 1_073_741_824),
  })
  .transform((env) => ({
    ...env,
    SWAGGER_ENABLED:
      env.SWAGGER_ENABLED === undefined || env.SWAGGER_ENABLED.trim() === ''
        ? env.NODE_ENV !== 'production'
        : ['true', '1', 'yes', 'on'].includes(env.SWAGGER_ENABLED.trim().toLowerCase()),
  }))
  .superRefine((env, ctx) => {
    try {
      new RegExp(env.DEVICE_ID_REGEX);
    } catch {
      ctx.addIssue({ code: 'custom', path: ['DEVICE_ID_REGEX'], message: 'must be a valid regular expression' });
    }
    if (env.MQTT_RECONNECT_MAX_PERIOD < env.MQTT_RECONNECT_PERIOD) {
      ctx.addIssue({
        code: 'custom',
        path: ['MQTT_RECONNECT_MAX_PERIOD'],
        message: 'must be greater than or equal to MQTT_RECONNECT_PERIOD',
      });
    }
    if (env.NODE_ENV === 'production' && env.CORS_ORIGINS.includes('*')) {
      ctx.addIssue({
        code: 'custom',
        path: ['CORS_ORIGINS'],
        message: 'wildcard "*" is not allowed in production; list the allowed origins explicitly',
      });
    }
    if ((env.MQTT_CERT_FILE && !env.MQTT_KEY_FILE) || (!env.MQTT_CERT_FILE && env.MQTT_KEY_FILE)) {
      ctx.addIssue({
        code: 'custom',
        path: ['MQTT_CERT_FILE'],
        message: 'MQTT_CERT_FILE and MQTT_KEY_FILE must be provided together',
      });
    }
  });

export type Env = z.output<typeof envSchema>;

export class EnvValidationError extends Error {
  constructor(public readonly issues: string[]) {
    super(`Invalid environment configuration:\n  - ${issues.join('\n  - ')}`);
    this.name = 'EnvValidationError';
  }
}

export function loadEnv(source: NodeJS.ProcessEnv = process.env): Env {
  const result = envSchema.safeParse(source);
  if (!result.success) {
    const issues = result.error.issues.map((i) => `${i.path.join('.') || '(root)'}: ${i.message}`);
    throw new EnvValidationError(issues);
  }
  return result.data;
}
