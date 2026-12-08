import pg from 'pg';
import { PrismaPg } from '@prisma/adapter-pg';
import { PrismaClient } from '../generated/prisma/client.js';
import type { Env } from './env.js';
import type { Logger } from '../utils/logger.js';
import { describeError } from '../utils/retry.js';

export type Database = PrismaClient;

export interface DatabaseHandle {
  prisma: PrismaClient;
  pool: pg.Pool;
  /** Lightweight connectivity probe used by health checks. */
  ping(timeoutMs?: number): Promise<boolean>;
  /** Session time zone and server encoding; both are verified at startup. */
  serverSettings(): Promise<{ timeZone: string; encoding: string }>;
  close(): Promise<void>;
}

/**
 * Creates the PostgreSQL pool and Prisma client. The pool is bounded (DB_POOL_MAX) and
 * callers that cannot obtain a connection within DB_POOL_CONNECTION_TIMEOUT_MS get an error
 * (classified as transient by the retry layer) instead of waiting forever.
 */
export function createDatabase(env: Env, logger: Logger): DatabaseHandle {
  const pool = new pg.Pool({
    connectionString: env.DATABASE_URL,
    max: env.DB_POOL_MAX,
    connectionTimeoutMillis: env.DB_POOL_CONNECTION_TIMEOUT_MS,
    idleTimeoutMillis: env.DB_POOL_IDLE_TIMEOUT_MS,
    statement_timeout: env.DB_STATEMENT_TIMEOUT_MS || undefined,
    application_name: 'mqtt-postgres-server',
    // REQUIRED: @prisma/adapter-pg writes DateTime values as UTC wall-clock text without an
    // offset and normalises timestamptz results to +00:00. Both are only correct when the
    // session time zone is UTC; otherwise every timestamp is shifted by the server's offset
    // (e.g. +05:30 on a server configured for Asia/Kolkata).
    options: '-c TimeZone=UTC',
  });
  // An idle client losing its connection must not crash the process.
  pool.on('error', (err) => {
    logger.error({ err: describeError(err) }, 'PostgreSQL idle client error');
  });

  const adapter = new PrismaPg(pool);
  const prisma = new PrismaClient({ adapter });

  let closed = false;
  return {
    prisma,
    pool,
    async ping(timeoutMs = 3_000) {
      let timer: NodeJS.Timeout | undefined;
      try {
        await Promise.race([
          pool.query('SELECT 1'),
          new Promise((_, reject) => {
            timer = setTimeout(() => reject(new Error('ping timeout')), timeoutMs);
          }),
        ]);
        return true;
      } catch {
        return false;
      } finally {
        if (timer) clearTimeout(timer);
      }
    },
    async serverSettings() {
      const r = await pool.query<{ tz: string; enc: string }>("SELECT current_setting('TimeZone') AS tz, current_setting('server_encoding') AS enc");
      return { timeZone: r.rows[0]?.tz ?? 'unknown', encoding: r.rows[0]?.enc ?? 'unknown' };
    },
    async close() {
      if (closed) return;
      closed = true;
      await prisma.$disconnect().catch(() => undefined);
      await pool.end().catch(() => undefined);
    },
  };
}
