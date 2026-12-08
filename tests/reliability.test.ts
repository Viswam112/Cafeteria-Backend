import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { MqttClient } from 'mqtt';
import { api, countRows, databaseUrl, publisher, query, resetDatabase, startTestApp, type TestApp } from './helpers/app.js';
import { startBroker, type TestBroker } from './helpers/broker.js';
import { startTcpProxy, type TcpProxy } from './helpers/tcp-proxy.js';
import { delay, waitFor } from './helpers/wait.js';

function viaProxy(proxy: TcpProxy): string {
  const url = new URL(databaseUrl());
  url.hostname = '127.0.0.1';
  url.port = String(proxy.port);
  return url.toString();
}

function spoolSegments(dir: string): string[] {
  return fs.existsSync(dir) ? fs.readdirSync(dir).filter((f) => f.startsWith('segment-')) : [];
}

describe('reliability: database outages, crash recovery, failure fallbacks', () => {
  let broker: TestBroker;
  let proxy: TcpProxy;
  let pub: MqttClient;
  const apps: TestApp[] = [];

  beforeAll(async () => {
    broker = await startBroker();
    const target = new URL(databaseUrl());
    proxy = await startTcpProxy(target.hostname, Number(target.port));
    pub = await publisher(broker.url);
  });

  afterAll(async () => {
    await pub?.endAsync();
    await proxy?.close();
    await broker?.close();
  });

  beforeEach(async () => {
    proxy.restore();
    await resetDatabase();
  });

  afterEach(async () => {
    proxy.restore();
    for (const a of apps.splice(0)) await a.stop();
  });

  async function start(overrides: Record<string, string> = {}) {
    const a = await startTestApp({ MQTT_BROKER_URL: broker.url, DATABASE_URL: viaProxy(proxy), ...overrides });
    apps.push(a);
    await a.app.services.mqtt.waitForConnection(5_000);
    await waitFor(() => a.app.services.subscriptions.list().every((s) => s.status === 'active'));
    return a;
  }

  it('keeps accepting messages while PostgreSQL is down and stores all of them after it recovers', async () => {
    const a = await start();
    await pub.publishAsync('devices/OUT1/telemetry', JSON.stringify({ temperature: 1 }), { qos: 1 });
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'OUT1'")) === 1);

    proxy.cut();
    // PUBACKs still arrive: messages are durably spooled before acknowledgement.
    for (let i = 0; i < 25; i++) {
      await pub.publishAsync('devices/OUT1/telemetry', JSON.stringify({ temperature: 2 + i }), { qos: 1 });
    }
    await waitFor(() => a.app.services.metrics.runtime.dbErrors > 0, 10_000, 50, 'database errors to be observed');
    expect(await countRows('mqtt_messages', "device_id = 'OUT1'")).toBe(1);
    expect(spoolSegments(a.env.SPOOL_DIR).length).toBeGreaterThan(0);
    const { body: health } = await api(a.baseUrl, '/api/health');
    expect(health.database.connected).toBe(false);

    proxy.restore();
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'OUT1'")) === 26, 20_000, 100, 'all messages after recovery');
    expect(await countRows('device_telemetry', "device_id = 'OUT1'")).toBe(26);
    expect(a.app.services.metrics.runtime.deadLettered).toBe(0);
    // Completed spool segments are cleaned up.
    await waitFor(() => spoolSegments(a.env.SPOOL_DIR).length <= 1, 10_000);
  });

  it('replays the spool after a crash so acknowledged messages are not lost', async () => {
    const spoolDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mqtt-spool-crash-'));
    const first = await start({ SPOOL_DIR: spoolDir, SHUTDOWN_TIMEOUT_MS: '1000' });
    proxy.cut();
    for (let i = 0; i < 10; i++) {
      await pub.publishAsync('devices/CRASH1/telemetry', JSON.stringify({ temperature: i }), { qos: 1 });
    }
    // All 10 delivered to (and acknowledged by) the ingestor, none stored yet.
    await waitFor(() => first.app.services.metrics.runtime.received === 10, 10_000, 20, 'delivery to the ingestor');
    // Simulated crash: the process stops while PostgreSQL is still unreachable.
    apps.splice(apps.indexOf(first), 1);
    await first.app.stop();
    expect(spoolSegments(spoolDir).length).toBeGreaterThan(0);
    expect(await countRows('mqtt_messages', "device_id = 'CRASH1'")).toBe(0);

    // Restart with PostgreSQL available: spooled messages are replayed exactly once.
    proxy.restore();
    const second = await start({ SPOOL_DIR: spoolDir });
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'CRASH1'")) === 10, 15_000);
    await waitFor(() => spoolSegments(spoolDir).length <= 1, 10_000);
    expect(second.app.services.metrics.runtime.persisted).toBe(10);
  });

  it('spool replay is idempotent (already-stored messages are not duplicated)', async () => {
    const spoolDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mqtt-spool-idem-'));
    const a = await start({ SPOOL_DIR: spoolDir });
    await pub.publishAsync('devices/IDEM1/telemetry', JSON.stringify({ temperature: 7 }), { qos: 1 });
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'IDEM1'")) === 1);
    const [row] = await query<{ id: string; received_at: Date }>("SELECT id, received_at FROM mqtt_messages WHERE device_id = 'IDEM1'");

    // Write a segment that contains the same message again (as if the process crashed after
    // the commit but before the spool entry was released).
    const line = {
      v: 1,
      id: row!.id,
      topic: 'devices/IDEM1/telemetry',
      payload: Buffer.from(JSON.stringify({ temperature: 7 })).toString('base64'),
      qos: 1,
      retain: false,
      dup: false,
      receivedAt: row!.received_at.toISOString(),
    };
    apps.splice(apps.indexOf(a), 1);
    await a.app.stop();
    fs.writeFileSync(path.join(spoolDir, 'segment-000000000000001-1-000000.jsonl'), `${JSON.stringify(line)}\n{"truncated":`);

    const b = await start({ SPOOL_DIR: spoolDir });
    await waitFor(() => b.app.services.metrics.runtime.duplicates === 1, 10_000, 50, 'duplicate replay to be skipped');
    expect(await countRows('mqtt_messages', "device_id = 'IDEM1'")).toBe(1);
    expect(await countRows('device_telemetry', "device_id = 'IDEM1'")).toBe(1);
    // The truncated line was preserved in the dead-letter directory for inspection.
    const dl = fs.readdirSync(path.join(spoolDir, 'dead-letter'));
    expect(fs.readFileSync(path.join(spoolDir, 'dead-letter', dl[0]!), 'utf8')).toMatch(/unparseable spool line/);
  });

  it('ack mode "database" withholds the broker acknowledgement until PostgreSQL commits', async () => {
    const a = await start({ MQTT_ACK_MODE: 'database' });
    // Observe the PUBACKs the ingestor itself sends to the broker.
    const pubacks: number[] = [];
    a.app.services.mqtt.getClient()!.on('packetsend', (p) => {
      if (p.cmd === 'puback') pubacks.push(Date.now());
    });
    proxy.cut();
    await pub.publishAsync('devices/ACK1/telemetry', JSON.stringify({ temperature: 3 }), { qos: 1 });
    await waitFor(() => a.app.services.metrics.runtime.received === 1, 5_000, 20, 'delivery to the ingestor');
    await delay(1_500);
    expect(pubacks).toHaveLength(0); // not acknowledged while PostgreSQL is down
    expect(await countRows('mqtt_messages', "device_id = 'ACK1'")).toBe(0);

    const restoredAt = Date.now();
    proxy.restore();
    await waitFor(() => pubacks.length === 1, 10_000, 20, 'PUBACK after commit');
    expect(pubacks[0]!).toBeGreaterThanOrEqual(restoredAt);
    expect(await countRows('mqtt_messages', "device_id = 'ACK1'")).toBe(1);
  });

  it('keeps the original message when storing its telemetry fails, and dead-letters only if the message itself cannot be stored', async () => {
    const a = await start();
    // Real PostgreSQL constraint violations (non-transient errors).
    await query('ALTER TABLE device_telemetry ADD CONSTRAINT test_reject_hot CHECK (temperature IS NULL OR temperature < 1000)');
    await query("ALTER TABLE mqtt_messages ADD CONSTRAINT test_reject_topic CHECK (topic <> 'devices/DEAD1/telemetry')");
    try {
      await pub.publishAsync('devices/HOT1/telemetry', JSON.stringify({ temperature: 1500 }), { qos: 1 });
      await pub.publishAsync('devices/OK1/telemetry', JSON.stringify({ temperature: 20 }), { qos: 1 });
      await pub.publishAsync('devices/DEAD1/telemetry', JSON.stringify({ temperature: 21 }), { qos: 1 });

      const [hot] = await waitFor(async () => {
        const r = await query<{ processing_status: string; processing_error: string; raw_payload: string }>(
          "SELECT * FROM mqtt_messages WHERE device_id = 'HOT1'",
        );
        return r.length ? r : null;
      });
      expect(hot!.processing_status).toBe('failed');
      expect(hot!.processing_error).toMatch(/normalized data could not be stored/);
      expect(hot!.raw_payload).toBe(JSON.stringify({ temperature: 1500 }));
      await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'OK1'")) === 1);

      await waitFor(() => a.app.services.metrics.runtime.deadLettered === 1, 10_000, 50, 'dead-letter');
      const dlDir = path.join(a.env.SPOOL_DIR, 'dead-letter');
      const content = fs.readdirSync(dlDir).map((f) => fs.readFileSync(path.join(dlDir, f), 'utf8')).join('');
      const record = JSON.parse(content.trim().split('\n').pop()!);
      expect(record.topic).toBe('devices/DEAD1/telemetry');
      expect(Buffer.from(record.payload, 'base64').toString()).toBe(JSON.stringify({ temperature: 21 }));
      expect(record.error).toMatch(/test_reject_topic|check constraint/i);
    } finally {
      await query('ALTER TABLE device_telemetry DROP CONSTRAINT IF EXISTS test_reject_hot');
      await query('ALTER TABLE mqtt_messages DROP CONSTRAINT IF EXISTS test_reject_topic');
    }
  });

  it('applies backpressure instead of growing memory when the queue is full', async () => {
    const a = await start({ INGEST_QUEUE_MAX: '5', INGEST_CONCURRENCY: '1', INGEST_BATCH_SIZE: '2' });
    proxy.cut();
    const sends = Array.from({ length: 30 }, (_, i) =>
      pub.publishAsync('devices/BP1/telemetry', JSON.stringify({ temperature: i }), { qos: 1 }),
    );
    await waitFor(() => a.app.services.metrics.runtime.received >= 6, 10_000);
    await delay(500);
    expect(a.app.services.ingestion.queueDepth).toBeLessThanOrEqual(5);
    expect(a.app.services.metrics.runtime.received).toBeLessThan(30); // intake paused
    proxy.restore();
    await Promise.all(sends);
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'BP1'")) === 30, 20_000);
  });
});
