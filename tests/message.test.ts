import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { MqttClient } from 'mqtt';
import { countRows, publisher, query, resetDatabase, startTestApp, type TestApp } from './helpers/app.js';
import { startBroker, type TestBroker } from './helpers/broker.js';
import { waitFor } from './helpers/wait.js';

interface MessageRow {
  id: string;
  topic: string;
  device_id: string | null;
  payload: unknown;
  raw_payload: string;
  raw_encoding: string;
  payload_format: string;
  message_type: string | null;
  qos: number;
  retained: boolean;
  received_at: Date;
  device_timestamp: Date | null;
  processing_status: string;
  processing_error: string | null;
}

async function messagesFor(deviceOrTopic: string): Promise<MessageRow[]> {
  return query<MessageRow>('SELECT * FROM mqtt_messages WHERE device_id = $1 OR topic = $1 ORDER BY received_at', [deviceOrTopic]);
}

describe('end-to-end message ingestion (real broker -> PostgreSQL)', () => {
  let broker: TestBroker;
  let app: TestApp;
  let pub: MqttClient;

  beforeAll(async () => {
    broker = await startBroker();
    await resetDatabase();
    app = await startTestApp({
      MQTT_BROKER_URL: broker.url,
      MQTT_TOPICS: 'devices/+/telemetry,devices/+/status,sensors/+/data,gateway/+/messages,raw/#',
    });
    await app.app.services.mqtt.waitForConnection(5_000);
    await waitFor(() => app.app.services.subscriptions.list().every((s) => s.status === 'active'));
    pub = await publisher(broker.url);
  });

  afterAll(async () => {
    await pub?.endAsync();
    await app?.stop();
    await broker?.close();
  });

  beforeEach(async () => {
    await resetDatabase();
    app.app.services.devices.invalidate();
  });

  it('stores a valid JSON GPS message with normalized telemetry', async () => {
    const payload = { deviceId: 'CAFE001', latitude: 17.385, longitude: 78.486, speed: 35.5, timestamp: '2026-12-03T10:30:00Z' };
    await pub.publishAsync('devices/CAFE001/telemetry', JSON.stringify(payload), { qos: 1 });

    const [row] = await waitFor(async () => {
      const r = await messagesFor('CAFE001');
      return r.length ? r : null;
    });
    expect(row).toMatchObject({
      topic: 'devices/CAFE001/telemetry',
      device_id: 'CAFE001',
      payload,
      raw_payload: JSON.stringify(payload),
      raw_encoding: 'utf8',
      payload_format: 'json',
      message_type: 'telemetry',
      qos: 1,
      retained: false,
      processing_status: 'processed',
      processing_error: null,
    });
    expect(row!.device_timestamp?.toISOString()).toBe('2026-12-03T10:30:00.000Z');

    const telemetry = await query('SELECT * FROM device_telemetry WHERE message_id = $1', [row!.id]);
    expect(telemetry).toHaveLength(1);
    expect(telemetry[0]).toMatchObject({ device_id: 'CAFE001', latitude: 17.385, longitude: 78.486, speed: 35.5, temperature: null });
  });

  it('stores non-JSON text payloads raw', async () => {
    await pub.publishAsync('devices/DEV-TXT/status', 'online', { qos: 1 });
    const [row] = await waitFor(async () => {
      const r = await messagesFor('DEV-TXT');
      return r.length ? r : null;
    });
    expect(row).toMatchObject({ payload: null, raw_payload: 'online', payload_format: 'text', processing_status: 'raw_only' });
    const [device] = await query('SELECT connection_status FROM devices WHERE device_id = $1', ['DEV-TXT']);
    expect(device!['connection_status']).toBe('online');
  });

  it('stores binary payloads losslessly (base64)', async () => {
    const bytes = Buffer.from([0x00, 0x9f, 0xff, 0x41, 0x00]);
    await pub.publishAsync('raw/bin', bytes, { qos: 1 });
    const [row] = await waitFor(async () => {
      const r = await messagesFor('raw/bin');
      return r.length ? r : null;
    });
    expect(row!.raw_encoding).toBe('base64');
    expect(Buffer.from(row!.raw_payload, 'base64').equals(bytes)).toBe(true);
  });

  it('keeps malformed JSON as invalid_payload without affecting later messages', async () => {
    await pub.publishAsync('devices/BROKEN/telemetry', '{"temperature": 21,', { qos: 1 });
    await pub.publishAsync('devices/BROKEN/telemetry', '{"temperature": 22}', { qos: 1 });
    const rows = await waitFor(async () => {
      const r = await messagesFor('BROKEN');
      return r.length === 2 ? r : null;
    });
    const bad = rows.find((r) => r.processing_status === 'invalid_payload')!;
    expect(bad.raw_payload).toBe('{"temperature": 21,');
    expect(bad.payload).toBeNull();
    expect(bad.processing_error).toMatch(/malformed JSON/);
    expect(rows.find((r) => r.processing_status === 'processed')).toBeDefined();
    expect(app.app.services.mqtt.isConnected()).toBe(true);
  });

  it('handles nested JSON with arrays', async () => {
    const payload = {
      deviceId: 'GW01',
      gateway: { fw: '2.1.0', uptime: 12345 },
      readings: [
        { sensor: 'a', temperature: 21.5, humidity: 40, ts: '2026-12-03T10:00:00Z' },
        { sensor: 'b', data: { temp: 22.5 }, battery: { level: 81, voltage: 3.7 }, ts: '2026-12-03T10:01:00Z' },
      ],
    };
    await pub.publishAsync('gateway/GW01/messages', JSON.stringify(payload), { qos: 1 });
    const [row] = await waitFor(async () => {
      const r = await messagesFor('GW01');
      return r.length ? r : null;
    });
    expect(row!.payload).toEqual(payload);
    const tel = await query('SELECT * FROM device_telemetry WHERE message_id = $1 ORDER BY recorded_at', [row!.id]);
    expect(tel).toHaveLength(2);
    expect(tel[0]).toMatchObject({ temperature: 21.5, humidity: 40 });
    expect(tel[0]!['additional_data']).toEqual({ sensor: 'a' });
    expect(tel[1]).toMatchObject({ temperature: 22.5, battery_level: 81 });
    expect(tel[1]!['additional_data']).toEqual({ sensor: 'b', battery: { voltage: 3.7 } });
  });

  it('separates messages from multiple devices', async () => {
    const devices = ['MULTI-1', 'MULTI-2', 'MULTI-3'];
    for (let i = 0; i < 30; i++) {
      const d = devices[i % 3]!;
      await pub.publishAsync(`sensors/${d}/data`, JSON.stringify({ temperature: 20 + i, humidity: 50 }), { qos: 1 });
    }
    await waitFor(async () => (await countRows('mqtt_messages', "device_id LIKE 'MULTI-%'")) === 30, 15_000);
    for (const d of devices) {
      expect(await countRows('mqtt_messages', 'device_id = $1', [d])).toBe(10);
      expect(await countRows('device_telemetry', 'device_id = $1', [d])).toBe(10);
    }
    expect(await countRows('devices', "device_id LIKE 'MULTI-%'")).toBe(3);
  });

  it('stores the message even when telemetry values are invalid', async () => {
    await pub.publishAsync('devices/BADTEL/telemetry', JSON.stringify({ latitude: 999, longitude: 78.4, temperature: 'n/a', battery: 64 }), { qos: 1 });
    const [row] = await waitFor(async () => {
      const r = await messagesFor('BADTEL');
      return r.length ? r : null;
    });
    expect(row!.processing_status).toBe('processed_with_warnings');
    expect(row!.processing_error).toMatch(/latitude=999 is out of range/);
    const tel = await query('SELECT * FROM device_telemetry WHERE message_id = $1', [row!.id]);
    expect(tel[0]).toMatchObject({ latitude: null, longitude: null, temperature: null, battery_level: 64 });
  });

  it('stores a message with a payload id only once when it is delivered twice', async () => {
    const msg = JSON.stringify({ messageId: 'abc-123', temperature: 19 });
    await pub.publishAsync('devices/DUP1/telemetry', msg, { qos: 1 });
    await pub.publishAsync('devices/DUP1/telemetry', msg, { qos: 1 });
    await pub.publishAsync('devices/DUP1/telemetry', JSON.stringify({ messageId: 'abc-124', temperature: 20 }), { qos: 1 });
    await waitFor(() => app.app.services.metrics.runtime.duplicates >= 1, 10_000, 50, 'duplicate detection');
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'DUP1'")) === 2, 10_000);
    expect(await countRows('device_telemetry', "device_id = 'DUP1'")).toBe(2);
  });

  it('updates device last_seen_at and status on every message', async () => {
    await pub.publishAsync('devices/SEEN1/status', JSON.stringify({ status: 'offline' }), { qos: 1 });
    const first = await waitFor(async () => {
      const [d] = await query<{ last_seen_at: Date; connection_status: string }>('SELECT * FROM devices WHERE device_id = $1', ['SEEN1']);
      return d?.last_seen_at ? d : null;
    });
    expect(first.connection_status).toBe('offline');

    await new Promise((r) => setTimeout(r, 20));
    await pub.publishAsync('devices/SEEN1/telemetry', JSON.stringify({ temperature: 30 }), { qos: 1 });
    const second = await waitFor(async () => {
      const [d] = await query<{ last_seen_at: Date; connection_status: string }>('SELECT * FROM devices WHERE device_id = $1', ['SEEN1']);
      return d && d.last_seen_at > first.last_seen_at ? d : null;
    });
    expect(second.connection_status).toBe('online');
  });

  it('records retained messages and QoS 0 / 2 deliveries', async () => {
    await pub.publishAsync('devices/QOS/telemetry', JSON.stringify({ temperature: 1 }), { qos: 0 });
    await pub.publishAsync('devices/QOS/telemetry', JSON.stringify({ temperature: 2 }), { qos: 2 });
    const rows = await waitFor(async () => {
      const r = await messagesFor('QOS');
      return r.length === 2 ? r : null;
    });
    expect(rows.map((r) => r.qos).sort()).toEqual([0, 2]);

    // A retained message is delivered to new subscribers with the retain flag.
    await pub.publishAsync('devices/RET/status', JSON.stringify({ status: 'online' }), { qos: 1, retain: true });
    await waitFor(async () => (await messagesFor('RET')).length === 1);
    await app.app.services.subscriptions.add('retained/check/#', 1, 'test');
    await pub.publishAsync('retained/check/x', 'r', { qos: 1, retain: true });
    await waitFor(async () => (await messagesFor('retained/check/x')).length >= 1);
    await app.app.services.subscriptions.remove('retained/check/#');
    await app.app.services.subscriptions.add('retained/check/#', 1, 'test');
    const retained = await waitFor(async () => {
      const r = await messagesFor('retained/check/x');
      return r.find((m) => m.retained) ?? null;
    });
    expect(retained.raw_payload).toBe('r');
    await app.app.services.subscriptions.remove('retained/check/#');
  });

  it('does not authorize unknown devices in manual registration mode', async () => {
    const manual = await startTestApp({ MQTT_BROKER_URL: broker.url, DEVICE_REGISTRATION_MODE: 'manual', MQTT_TOPICS: 'secure/+/telemetry' });
    try {
      await manual.app.services.mqtt.waitForConnection(5_000);
      await waitFor(() => manual.app.services.subscriptions.list().every((s) => s.status === 'active'));
      await pub.publishAsync('secure/NEWDEV/telemetry', JSON.stringify({ temperature: 5 }), { qos: 1 });
      const [row] = await waitFor(async () => {
        const r = await messagesFor('NEWDEV');
        return r.length ? r : null;
      });
      expect(row!.processing_status).toBe('unauthorized_device');
      expect(await countRows('device_telemetry', "device_id = 'NEWDEV'")).toBe(0);
      const [device] = await query('SELECT authorized, registration_source FROM devices WHERE device_id = $1', ['NEWDEV']);
      expect(device).toMatchObject({ authorized: false, registration_source: 'discovered' });
    } finally {
      await manual.stop();
    }
  });
});
