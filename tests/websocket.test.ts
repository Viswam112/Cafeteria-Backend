import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import type { MqttClient } from 'mqtt';
import { api, countRows, publisher, resetDatabase, startTestApp, type Json, type TestApp } from './helpers/app.js';
import { startBroker, type TestBroker } from './helpers/broker.js';
import { delay, waitFor } from './helpers/wait.js';

/** A WebSocket test client that records every event it receives. */
async function wsClient(url: string) {
  const ws = new WebSocket(url);
  const events: Json[] = [];
  ws.on('message', (data) => events.push(JSON.parse(String(data))));
  await new Promise<void>((resolve, reject) => {
    ws.once('open', () => resolve());
    ws.once('error', reject);
    ws.once('unexpected-response', (_req, res) => reject(new Error(`HTTP ${res.statusCode}`)));
  });
  await waitFor(() => events.find((e) => e.event === 'connected'));
  return {
    ws,
    events,
    send: (msg: unknown) => ws.send(JSON.stringify(msg)),
    messages: () => events.filter((e) => e.event === 'mqtt_message').map((e) => e.data),
    close: () => ws.close(),
  };
}

describe('WebSocket real-time events', () => {
  let broker: TestBroker;
  let app: TestApp;
  let pub: MqttClient;
  let wsBase: string;

  beforeAll(async () => {
    broker = await startBroker();
    await resetDatabase();
    app = await startTestApp({ MQTT_BROKER_URL: broker.url, MQTT_TOPICS: 'devices/+/telemetry,devices/+/status' });
    await app.app.services.mqtt.waitForConnection(5_000);
    await waitFor(() => app.app.services.subscriptions.list().every((s) => s.status === 'active'));
    pub = await publisher(broker.url);
    wsBase = app.baseUrl.replace('http', 'ws');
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

  it('rejects connections without a valid token', async () => {
    await expect(wsClient(`${wsBase}/ws`)).rejects.toThrow(/401/);
    await expect(wsClient(`${wsBase}/ws?token=garbage`)).rejects.toThrow(/401/);
    await expect(wsClient(`${wsBase}/ws?token=${app.token('metrics')}`)).rejects.toThrow(/403/);
  });

  it('delivers persisted messages to subscribed clients, filtered by device and topic', async () => {
    const byDevice = await wsClient(`${wsBase}/ws?token=${app.token('viewer')}`);
    const byTopic = await wsClient(`${wsBase}/ws?token=${app.token('viewer')}`);
    const nothing = await wsClient(`${wsBase}/ws?token=${app.token('viewer')}`);
    byDevice.send({ action: 'subscribe', deviceIds: ['CAFE001'] });
    byTopic.send({ action: 'subscribe', topics: ['devices/+/status'] });
    await waitFor(() => byDevice.events.find((e) => e.event === 'subscribed'));
    await waitFor(() => byTopic.events.find((e) => e.event === 'subscribed'));

    await pub.publishAsync(
      'devices/CAFE001/telemetry',
      JSON.stringify({ deviceId: 'CAFE001', latitude: 17.385, longitude: 78.486, speed: 35.5, timestamp: '2026-12-03T10:30:00Z' }),
      { qos: 1 },
    );
    await pub.publishAsync('devices/OTHER/status', JSON.stringify({ status: 'online' }), { qos: 1 });

    const [event] = await waitFor(() => (byDevice.messages().length ? byDevice.messages() : null));
    expect(event).toMatchObject({
      deviceId: 'CAFE001',
      topic: 'devices/CAFE001/telemetry',
      latitude: 17.385,
      longitude: 78.486,
      speed: 35.5,
      processingStatus: 'processed',
      deviceTimestamp: '2026-12-03T10:30:00.000Z',
    });
    expect(event.receivedAt).toMatch(/Z$/);
    // Broadcast only after persistence: the message id refers to a committed row.
    const stored = await api(app.baseUrl, `/api/mqtt/messages/${event.messageId}`, { token: app.token('viewer') });
    expect(stored.status).toBe(200);

    const [statusEvent] = await waitFor(() => (byTopic.messages().length ? byTopic.messages() : null));
    expect(statusEvent).toMatchObject({ deviceId: 'OTHER', topic: 'devices/OTHER/status' });
    await delay(300);
    expect(byDevice.messages()).toHaveLength(1);
    expect(byTopic.messages()).toHaveLength(1);
    expect(nothing.messages()).toHaveLength(0);

    byDevice.send({ action: 'unsubscribe', deviceIds: ['CAFE001'] });
    await waitFor(() => byDevice.events.filter((e) => e.event === 'subscribed').length === 2);
    await pub.publishAsync('devices/CAFE001/telemetry', JSON.stringify({ speed: 1 }), { qos: 1 });
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'CAFE001'")) === 2);
    await delay(200);
    expect(byDevice.messages()).toHaveLength(1);

    for (const c of [byDevice, byTopic, nothing]) c.close();
  });

  it('does not stream unauthorized devices to viewers, but does to admins', async () => {
    const viewer = await wsClient(`${wsBase}/ws?token=${app.token('viewer')}`);
    const admin = await wsClient(`${wsBase}/ws?token=${app.token('admin')}`);
    viewer.send({ action: 'subscribe', topics: ['#'] });
    admin.send({ action: 'subscribe', topics: ['#'] });
    await waitFor(() => viewer.events.find((e) => e.event === 'subscribed') && admin.events.find((e) => e.event === 'subscribed'));

    await api(app.baseUrl, '/api/devices', { token: app.token('admin'), method: 'POST', body: { deviceId: 'BLOCKED9', authorized: false } });
    await pub.publishAsync('devices/BLOCKED9/telemetry', JSON.stringify({ temperature: 2 }), { qos: 1 });
    await waitFor(() => admin.messages().length === 1);
    await delay(300);
    expect(viewer.messages()).toHaveLength(0);
    expect(admin.messages()[0]).toMatchObject({ deviceId: 'BLOCKED9', processingStatus: 'unauthorized_device' });
    viewer.close();
    admin.close();
  });

  it('validates client messages', async () => {
    const c = await wsClient(`${wsBase}/ws?token=${app.token('viewer')}`);
    c.send({ action: 'subscribe', topics: ['a/#/b'] });
    c.ws.send('not json');
    await waitFor(() => c.events.filter((e) => e.event === 'error').length === 2);
    expect(c.events.filter((e) => e.event === 'error').map((e) => e.data.code)).toEqual(['INVALID_TOPIC', 'INVALID_MESSAGE']);
    c.send({ action: 'ping' });
    await waitFor(() => c.events.find((e) => e.event === 'pong'));
    expect(app.app.services.metrics.wsClients).toBeDefined();
    c.close();
  });
});
