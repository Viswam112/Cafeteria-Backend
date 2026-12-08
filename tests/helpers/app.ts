import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import pg from 'pg';
import { connectAsync, type MqttClient } from 'mqtt';
import { inject } from 'vitest';
import { loadEnv, type Env } from '../../src/config/env.js';
import { createLogger } from '../../src/utils/logger.js';
import { createApplication, type Application } from '../../src/application.js';
import type { Role } from '../../src/middleware/auth.middleware.js';

export const TEST_SECRET = 'test-secret-that-is-at-least-32-characters-long';

export function databaseUrl(): string {
  return inject('databaseUrl');
}

let counter = 0;

export function testEnv(overrides: Record<string, string> = {}): Env {
  counter++;
  return loadEnv({
    NODE_ENV: 'test',
    HOST: '127.0.0.1',
    PORT: '0',
    LOG_LEVEL: process.env['TEST_LOG_LEVEL'] ?? 'silent',
    DATABASE_URL: databaseUrl(),
    DB_POOL_MAX: '5',
    DB_POOL_CONNECTION_TIMEOUT_MS: '1500',
    MQTT_BROKER_URL: 'mqtt://127.0.0.1:1',
    MQTT_CLIENT_ID: `test-ingestor-${process.pid}-${counter}`,
    MQTT_TOPICS: 'devices/+/telemetry,devices/+/status,sensors/+/data',
    MQTT_RECONNECT_PERIOD: '200',
    MQTT_RECONNECT_MAX_PERIOD: '1000',
    MQTT_CONNECT_TIMEOUT: '2000',
    MQTT_CLEAN: 'true',
    API_AUTH_SECRET: TEST_SECRET,
    DEVICE_REGISTRATION_MODE: 'auto',
    INGEST_RETRY_BASE_MS: '50',
    INGEST_RETRY_MAX_MS: '400',
    INGEST_BATCH_WAIT_MS: '5',
    SPOOL_DIR: fs.mkdtempSync(path.join(os.tmpdir(), 'mqtt-spool-')),
    SHUTDOWN_TIMEOUT_MS: '10000',
    RATE_LIMIT_MAX: '10000',
    ...overrides,
  });
}

export interface TestApp {
  app: Application;
  env: Env;
  baseUrl: string;
  token(role?: Role, sub?: string): string;
  stop(): Promise<void>;
}

export async function startTestApp(overrides: Record<string, string> = {}): Promise<TestApp> {
  const env = testEnv(overrides);
  const logger = createLogger({ level: env.LOG_LEVEL });
  const app = await createApplication(env, logger, { collectDefaultMetrics: false });
  await app.start();
  const addr = app.http.server.address() as { port: number };
  let stopped = false;
  return {
    app,
    env,
    baseUrl: `http://127.0.0.1:${addr.port}`,
    token: (role: Role = 'viewer', sub = `test-${role}`) => app.http.jwt.sign({ sub, role }),
    stop: async () => {
      if (stopped) return;
      stopped = true;
      await app.stop();
      fs.rmSync(env.SPOOL_DIR, { recursive: true, force: true });
    },
  };
}

/** Removes all rows from all application tables of the isolated test database. */
export async function resetDatabase(): Promise<void> {
  await query('TRUNCATE device_telemetry, mqtt_messages, devices, mqtt_subscriptions, cafeterias, users CASCADE');
}

export async function query<T extends pg.QueryResultRow = Record<string, unknown>>(sql: string, params: unknown[] = []): Promise<T[]> {
  const client = new pg.Client({ connectionString: databaseUrl() });
  await client.connect();
  try {
    return (await client.query<T>(sql, params)).rows;
  } finally {
    await client.end();
  }
}

export async function countRows(table: 'mqtt_messages' | 'device_telemetry' | 'devices', where = 'TRUE', params: unknown[] = []): Promise<number> {
  const rows = await query<{ n: string }>(`SELECT count(*)::text AS n FROM ${table} WHERE ${where}`, params);
  return Number(rows[0]!.n);
}

/** A device-side MQTT client used to publish real messages to the test broker. */
export async function publisher(brokerUrl: string, opts: { username?: string; password?: string } = {}): Promise<MqttClient> {
  return connectAsync(brokerUrl, { clientId: `test-device-${process.pid}-${++counter}`, reconnectPeriod: 0, ...opts });
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Json = any;

/** Minimal HTTP client for API tests. */
export async function api(
  baseUrl: string,
  path: string,
  opts: { token?: string; method?: string; body?: unknown; headers?: Record<string, string> } = {},
): Promise<{ status: number; body: Json; headers: Headers }> {
  const res = await fetch(`${baseUrl}${path}`, {
    method: opts.method ?? 'GET',
    headers: {
      ...(opts.token ? { authorization: `Bearer ${opts.token}` } : {}),
      ...(opts.body !== undefined ? { 'content-type': 'application/json' } : {}),
      ...opts.headers,
    },
    body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
  });
  const text = await res.text();
  let body: Json = text;
  try {
    body = text ? JSON.parse(text) : null;
  } catch {
    /* non-JSON body (e.g. Prometheus metrics) */
  }
  return { status: res.status, body, headers: res.headers };
}
