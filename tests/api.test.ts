import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { MqttClient } from 'mqtt';
import { api, countRows, publisher, resetDatabase, startTestApp, type TestApp } from './helpers/app.js';
import { startBroker, type TestBroker } from './helpers/broker.js';
import { waitFor } from './helpers/wait.js';

describe('REST API', () => {
  let broker: TestBroker;
  let app: TestApp;
  let pub: MqttClient;
  let viewer: string;
  let admin: string;

  beforeAll(async () => {
    broker = await startBroker();
    await resetDatabase();
    app = await startTestApp({ MQTT_BROKER_URL: broker.url, CORS_ORIGINS: 'http://allowed.example' });
    await app.app.services.mqtt.waitForConnection(5_000);
    await waitFor(() => app.app.services.subscriptions.list().every((s) => s.status === 'active'));
    pub = await publisher(broker.url);
    viewer = app.token('viewer');
    admin = app.token('admin');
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

  async function seed(deviceId: string, n: number, topicKind = 'telemetry') {
    for (let i = 0; i < n; i++) {
      await pub.publishAsync(`devices/${deviceId}/${topicKind}`, JSON.stringify({ temperature: 20 + i, latitude: 17.385, longitude: 78.486 }), { qos: 1 });
    }
    await waitFor(async () => (await countRows('mqtt_messages', 'device_id = $1', [deviceId])) === n, 15_000);
  }

  it('GET /api/health is public and reports component status', async () => {
    const r = await api(app.baseUrl, '/api/health');
    expect(r.status).toBe(200);
    expect(r.body).toMatchObject({ status: 'ok', mqtt: { connected: true }, database: { connected: true } });
    expect(typeof r.body.uptimeSeconds).toBe('number');
    expect(r.body.timestamp).toMatch(/Z$/);
    expect(JSON.stringify(r.body)).not.toMatch(/postgres(ql)?:\/\/|password/i);
    expect((await api(app.baseUrl, '/api/health/ready')).status).toBe(200);
  });

  it('requires authentication and enforces roles', async () => {
    expect((await api(app.baseUrl, '/api/mqtt/messages')).status).toBe(401);
    expect((await api(app.baseUrl, '/api/mqtt/messages', { token: 'not-a-jwt' })).status).toBe(401);
    const forged = app.app.http.jwt.sign({ sub: 'x', role: 'viewer' }).replace(/.$/, 'A');
    expect((await api(app.baseUrl, '/api/mqtt/messages', { token: forged })).status).toBe(401);
    expect((await api(app.baseUrl, '/api/mqtt/messages', { token: viewer })).status).toBe(200);
    const r = await api(app.baseUrl, '/api/mqtt/subscriptions', { token: viewer, method: 'POST', body: { topic: 'x/+/y' } });
    expect(r.status).toBe(403);
    expect(r.body.error.code).toBe('FORBIDDEN');
    expect((await api(app.baseUrl, '/api/metrics', { token: viewer })).status).toBe(403);
    const metrics = await api(app.baseUrl, '/api/metrics', { token: app.token('metrics') });
    expect(metrics.status).toBe(200);
    expect(metrics.body).toMatch(/mqtt_messages_received_total/);
  });

  it('paginates messages and filters by device, topic, status and date range', async () => {
    await seed('PAGE1', 7);
    await seed('PAGE2', 3);

    const p1 = await api(app.baseUrl, '/api/mqtt/messages?page=1&limit=3&deviceId=PAGE1', { token: viewer });
    expect(p1.status).toBe(200);
    expect(p1.body.pagination).toEqual({ page: 1, limit: 3, total: 7, totalPages: 3 });
    expect(p1.body.data).toHaveLength(3);
    expect(p1.body.data[0].rawPayload).toBeUndefined(); // raw omitted from lists by default

    const p3 = await api(app.baseUrl, '/api/mqtt/messages?page=3&limit=3&deviceId=PAGE1', { token: viewer });
    expect(p3.body.data).toHaveLength(1);
    const allIds = new Set([...p1.body.data, ...(await api(app.baseUrl, '/api/mqtt/messages?page=2&limit=3&deviceId=PAGE1', { token: viewer })).body.data, ...p3.body.data].map((m: { id: string }) => m.id));
    expect(allIds.size).toBe(7);

    const byTopic = await api(app.baseUrl, `/api/mqtt/messages?topic=${encodeURIComponent('devices/PAGE2/telemetry')}&includeRaw=true`, { token: viewer });
    expect(byTopic.body.pagination.total).toBe(3);
    expect(byTopic.body.data[0].rawPayload).toBeDefined();
    const byPrefix = await api(app.baseUrl, `/api/mqtt/messages?topic=${encodeURIComponent('devices/#')}`, { token: viewer });
    expect(byPrefix.body.pagination.total).toBe(10);

    const future = await api(app.baseUrl, '/api/mqtt/messages?startDate=2999-01-01T00:00:00Z', { token: viewer });
    expect(future.body.pagination.total).toBe(0);
    const ok = await api(app.baseUrl, '/api/mqtt/messages?processingStatus=processed', { token: viewer });
    expect(ok.body.pagination.total).toBe(10);
  });

  it('returns structured validation errors', async () => {
    const r = await api(app.baseUrl, '/api/mqtt/messages?limit=100000', { token: viewer });
    expect(r.status).toBe(400);
    expect(r.body.error.code).toBe('VALIDATION_ERROR');
    expect(r.body.requestId).toBeDefined();
    expect((await api(app.baseUrl, '/api/mqtt/messages?startDate=yesterday', { token: viewer })).status).toBe(400);
    expect((await api(app.baseUrl, '/api/mqtt/messages?startDate=2026-12-02&endDate=2026-12-01', { token: viewer })).status).toBe(400);
    expect((await api(app.baseUrl, '/api/mqtt/messages?topic=a/%2B/b', { token: viewer })).status).toBe(400);
    expect((await api(app.baseUrl, '/api/mqtt/messages/not-a-uuid', { token: viewer })).status).toBe(400);
    expect((await api(app.baseUrl, '/api/devices/bad%20id', { token: viewer })).status).toBe(400);
    const nf = await api(app.baseUrl, '/api/nope', { token: viewer });
    expect(nf.status).toBe(404);
    expect(nf.body.error.code).toBe('NOT_FOUND');
  });

  it('returns a single message with its telemetry', async () => {
    await seed('ONE1', 1);
    const list = await api(app.baseUrl, '/api/mqtt/messages?deviceId=ONE1', { token: viewer });
    const id = list.body.data[0].id;
    const r = await api(app.baseUrl, `/api/mqtt/messages/${id}`, { token: viewer });
    expect(r.status).toBe(200);
    expect(r.body.data).toMatchObject({ id, deviceId: 'ONE1', topic: 'devices/ONE1/telemetry', processingStatus: 'processed' });
    expect(r.body.data.rawPayload).toBe(JSON.stringify({ temperature: 20, latitude: 17.385, longitude: 78.486 }));
    expect(r.body.data.telemetry[0]).toMatchObject({ temperature: 20, latitude: 17.385 });
    expect((await api(app.baseUrl, '/api/mqtt/messages/00000000-0000-7000-8000-000000000000', { token: viewer })).status).toBe(404);
  });

  it('serves device endpoints: list, details, messages, telemetry, latest', async () => {
    await seed('DEVA', 4);
    await seed('DEVB', 2);

    const list = await api(app.baseUrl, '/api/devices?limit=10', { token: viewer });
    expect(list.body.pagination.total).toBe(2);
    expect(list.body.data.map((d: { deviceId: string }) => d.deviceId).sort()).toEqual(['DEVA', 'DEVB']);

    const details = await api(app.baseUrl, '/api/devices/DEVA', { token: viewer });
    expect(details.body.data).toMatchObject({ deviceId: 'DEVA', connectionStatus: 'online', authorized: true });
    expect(details.body.data.lastSeenAt).toBeTruthy();

    const msgs = await api(app.baseUrl, '/api/devices/DEVA/messages?limit=2', { token: viewer });
    expect(msgs.body.pagination).toMatchObject({ total: 4, totalPages: 2 });

    const tel = await api(app.baseUrl, '/api/devices/DEVA/telemetry?limit=10', { token: viewer });
    expect(tel.body.pagination.total).toBe(4);
    expect(tel.body.data[0]).toMatchObject({ deviceId: 'DEVA', latitude: 17.385, longitude: 78.486 });

    const latest = await api(app.baseUrl, '/api/devices/DEVA/latest', { token: viewer });
    expect(latest.body.data.latestMessage.deviceId).toBe('DEVA');
    expect(latest.body.data.latestTelemetry.temperature).toBe(23);
    expect(latest.body.data.lastKnownValues.temperature.value).toBe(23);
    expect(latest.body.data.lastKnownValues.latitude.value).toBe(17.385);

    expect((await api(app.baseUrl, '/api/devices/NOPE/latest', { token: viewer })).status).toBe(404);
  });

  it('hides unauthorized devices from viewers and lets admins manage them', async () => {
    await seed('BLOCK1', 1);
    const patch = await api(app.baseUrl, '/api/devices/BLOCK1', { token: admin, method: 'PATCH', body: { authorized: false, deviceName: 'Block 1 Sensor' } });
    expect(patch.status).toBe(200);
    expect(patch.body.data).toMatchObject({ authorized: false, deviceName: 'Block 1 Sensor' });
    expect((await api(app.baseUrl, '/api/devices/BLOCK1', { token: viewer })).status).toBe(404);
    expect((await api(app.baseUrl, '/api/devices/BLOCK1', { token: admin })).status).toBe(200);
    expect((await api(app.baseUrl, '/api/devices?authorized=false', { token: admin })).body.pagination.total).toBe(1);

    // Blocked devices keep being stored, but without telemetry.
    await pub.publishAsync('devices/BLOCK1/telemetry', JSON.stringify({ temperature: 1 }), { qos: 1 });
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'BLOCK1' AND processing_status = 'unauthorized_device'")) === 1);
    expect(await countRows('device_telemetry', "device_id = 'BLOCK1'")).toBe(1);

    const created = await api(app.baseUrl, '/api/devices', { token: admin, method: 'POST', body: { deviceId: 'NEW-REG', deviceType: 'occupancy-sensor', metadata: { floor: 1 } } });
    expect(created.status).toBe(201);
    expect(created.body.data).toMatchObject({ deviceId: 'NEW-REG', authorized: true, registrationSource: 'manual', metadata: { floor: 1 } });
    expect((await api(app.baseUrl, '/api/devices', { token: admin, method: 'POST', body: { deviceId: 'NEW-REG' } })).status).toBe(409);
    expect((await api(app.baseUrl, '/api/devices', { token: viewer, method: 'POST', body: { deviceId: 'X1' } })).status).toBe(403);
  });

  it('returns statistics', async () => {
    await seed('STAT1', 3);
    await pub.publishAsync('devices/STAT2/telemetry', '{bad json', { qos: 1 });
    await waitFor(async () => (await countRows('mqtt_messages')) === 4);
    await new Promise((r) => setTimeout(r, 5_100)); // statistics are cached for 5 s
    const r = await api(app.baseUrl, '/api/mqtt/statistics', { token: viewer });
    expect(r.status).toBe(200);
    expect(r.body.data).toMatchObject({
      totalMessages: 4,
      successfullyPersistedMessages: 4,
      successfullyProcessedMessages: 3,
      failedMessages: 1,
      messagesToday: 4,
      totalDevices: 2,
      activeDevices: 2,
      inactiveDevices: 0,
      mqtt: { connected: true },
    });
    expect(r.body.data.messagesByStatus).toEqual({ processed: 3, invalid_payload: 1 });
    expect(r.body.data.lastMessageReceivedAt).toBeTruthy();
  });

  it('adds and removes topic subscriptions at runtime without restart (admin only)', async () => {
    const bad = await api(app.baseUrl, '/api/mqtt/subscriptions', { token: admin, method: 'POST', body: { topic: 'a/#/b' } });
    expect(bad.status).toBe(400);
    expect((await api(app.baseUrl, '/api/mqtt/subscriptions', { token: admin, method: 'POST', body: { topic: '$SYS/#' } })).status).toBe(403);
    expect((await api(app.baseUrl, '/api/mqtt/subscriptions', { token: admin, method: 'POST', body: { topic: 'devices/+/telemetry' } })).status).toBe(409);

    const add = await api(app.baseUrl, '/api/mqtt/subscriptions', { token: admin, method: 'POST', body: { topic: 'bms/cafeteria/+/telemetry', qos: 1 } });
    expect(add.status).toBe(201);
    expect(add.body.data).toMatchObject({ topic: 'bms/cafeteria/+/telemetry', status: 'active', source: 'database' });

    await pub.publishAsync('bms/cafeteria/CAFE77/telemetry', JSON.stringify({ lat: 17.4, lng: 78.5 }), { qos: 1 });
    await waitFor(async () => (await countRows('device_telemetry', "device_id = 'CAFE77'")) === 1);

    const list = await api(app.baseUrl, '/api/mqtt/subscriptions', { token: viewer });
    expect(list.body.data.map((s: { topic: string }) => s.topic)).toContain('bms/cafeteria/+/telemetry');

    const del = await api(app.baseUrl, `/api/mqtt/subscriptions?topic=${encodeURIComponent('bms/cafeteria/+/telemetry')}`, { token: admin, method: 'DELETE' });
    expect(del.status).toBe(204);
    expect((await api(app.baseUrl, `/api/mqtt/subscriptions?topic=${encodeURIComponent('devices/+/telemetry')}`, { token: admin, method: 'DELETE' })).status).toBe(409);
    await pub.publishAsync('bms/cafeteria/CAFE77/telemetry', JSON.stringify({ lat: 1, lng: 1 }), { qos: 1 });
    await new Promise((r) => setTimeout(r, 500));
    expect(await countRows('mqtt_messages', "device_id = 'CAFE77'")).toBe(1);
  });

  it('applies the CORS allowlist', async () => {
    const allowed = await api(app.baseUrl, '/api/health', { headers: { origin: 'http://allowed.example' } });
    expect(allowed.headers.get('access-control-allow-origin')).toBe('http://allowed.example');
    const denied = await api(app.baseUrl, '/api/health', { headers: { origin: 'http://evil.example' } });
    expect(denied.headers.get('access-control-allow-origin')).toBeNull();
  });

  it('serves the OpenAPI document', async () => {
    const r = await api(app.baseUrl, '/docs/json');
    expect(r.status).toBe(200);
    expect(Object.keys(r.body.paths)).toEqual(expect.arrayContaining(['/api/health', '/api/mqtt/messages', '/api/devices/{deviceId}/latest']));
  });
});

describe('REST API rate limiting', () => {
  it('returns 429 when the limit is exceeded', async () => {
    const app = await startTestApp({ RATE_LIMIT_MAX: '3' });
    try {
      const codes: number[] = [];
      for (let i = 0; i < 3; i++) codes.push((await api(app.baseUrl, '/api/health')).status);
      // Health is 200 even while MQTT is unreachable (it reports "degraded" in the body).
      expect(codes).toEqual([200, 200, 200]);
      const last = await api(app.baseUrl, '/api/health');
      expect(last.status).toBe(429);
      expect(last.body.error.code).toBe('RATE_LIMITED');
    } finally {
      await app.stop();
    }
  });
});
