import { describe, expect, it } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { api, countRows, publisher, resetDatabase, startTestApp } from './helpers/app.js';
import { startBroker } from './helpers/broker.js';
import { waitFor } from './helpers/wait.js';

describe('graceful shutdown', () => {
  it('drains accepted messages into PostgreSQL, disconnects from the broker and stops serving', async () => {
    await resetDatabase();
    const broker = await startBroker();
    const spoolDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mqtt-spool-shutdown-'));
    // Slow batches (1 worker, small batches) so messages are still queued when shutdown starts.
    const t = await startTestApp({
      MQTT_BROKER_URL: broker.url,
      SPOOL_DIR: spoolDir,
      INGEST_CONCURRENCY: '1',
      INGEST_BATCH_SIZE: '5',
      INGEST_BATCH_WAIT_MS: '50',
    });
    try {
      await t.app.services.mqtt.waitForConnection(5_000);
      await waitFor(() => t.app.services.subscriptions.list().every((s) => s.status === 'active'));
      const pub = await publisher(broker.url);
      for (let i = 0; i < 200; i++) {
        await pub.publishAsync(`devices/SD${i % 5}/telemetry`, JSON.stringify({ temperature: i }), { qos: 1 });
      }
      await pub.endAsync();
      await waitFor(() => t.app.services.metrics.runtime.received === 200, 15_000, 20, 'all messages received');

      await t.app.stop();

      expect(await countRows('mqtt_messages', "device_id LIKE 'SD%'")).toBe(200);
      expect(t.app.services.mqtt.getStatus().state).toBe('closed');
      expect(t.app.services.ingestion.queueDepth).toBe(0);
      // Every spool segment was released (all messages committed).
      expect(fs.readdirSync(spoolDir).filter((f) => f.startsWith('segment-'))).toEqual([]);
      await expect(api(t.baseUrl, '/api/health')).rejects.toThrow();
      // Idempotent: a second stop (e.g. SIGTERM after SIGINT) is harmless.
      await t.app.stop();
    } finally {
      await t.stop();
      await broker.close();
    }
  });
});
