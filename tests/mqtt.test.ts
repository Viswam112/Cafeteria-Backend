import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import net from 'node:net';
import { api, countRows, publisher, resetDatabase, startTestApp, type TestApp } from './helpers/app.js';
import { startBroker, type TestBroker } from './helpers/broker.js';
import { waitFor } from './helpers/wait.js';

async function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = net.createServer().listen(0, '127.0.0.1', () => {
      const { port } = s.address() as net.AddressInfo;
      s.close(() => resolve(port));
    });
  });
}

describe('MQTT connection and subscriptions', () => {
  let app: TestApp | undefined;
  let broker: TestBroker | undefined;

  beforeEach(async () => {
    await resetDatabase();
  });

  afterEach(async () => {
    await app?.stop();
    await broker?.close();
    app = undefined;
    broker = undefined;
  });

  it('connects to the broker and subscribes to every configured topic (incl. wildcards)', async () => {
    broker = await startBroker();
    app = await startTestApp({ MQTT_BROKER_URL: broker.url, MQTT_TOPICS: 'devices/+/telemetry,devices/+/status:2,sensors/#:0' });
    await app.app.services.mqtt.waitForConnection(5_000);
    const subs = await waitFor(() => {
      const list = app!.app.services.subscriptions.list();
      return list.every((s) => s.status === 'active') ? list : null;
    });
    expect(subs.map((s) => [s.topic, s.qos, s.grantedQos])).toEqual([
      ['devices/+/telemetry', 1, 1],
      ['devices/+/status', 2, 2],
      ['sensors/#', 0, 0],
    ]);
    const status = app.app.services.mqtt.getStatus();
    expect(status).toMatchObject({ connected: true, state: 'connected', authFailed: false });
    expect(status.broker).not.toMatch(/password/i);
  });

  it('keeps running when the broker is unavailable, then connects once it appears', async () => {
    const port = await freePort();
    app = await startTestApp({ MQTT_BROKER_URL: `mqtt://127.0.0.1:${port}` });
    // HTTP API is up even though MQTT is not.
    const { body: health } = await api(app.baseUrl, '/api/health');
    expect(health.mqtt.connected).toBe(false);
    expect(health.status).toBe('degraded');
    await waitFor(() => app!.app.services.mqtt.getStatus().reconnectCount >= 1, 5_000, 50, 'reconnect attempts');
    expect(app.app.services.mqtt.getStatus().lastError).toMatch(/ECONNREFUSED/);

    broker = await startBroker({ port });
    await app.app.services.mqtt.waitForConnection(10_000);
    expect(app.app.services.mqtt.isConnected()).toBe(true);
  });

  it('reports authentication failures without crashing and recovers with valid credentials', async () => {
    broker = await startBroker({ credentials: { username: 'ingestor', password: 'right' } });
    app = await startTestApp({ MQTT_BROKER_URL: broker.url, MQTT_USERNAME: 'ingestor', MQTT_PASSWORD: 'wrong' });
    await waitFor(() => app!.app.services.mqtt.getStatus().authFailed, 5_000, 50, 'auth failure');
    expect(app.app.services.mqtt.isConnected()).toBe(false);
    expect(app.app.services.mqtt.getStatus().lastError).toMatch(/Bad username or password|Not authorized/i);
    await app.stop();

    app = await startTestApp({ MQTT_BROKER_URL: broker.url, MQTT_USERNAME: 'ingestor', MQTT_PASSWORD: 'right' });
    await app.app.services.mqtt.waitForConnection(5_000);
    expect(app.app.services.mqtt.getStatus().authFailed).toBe(false);
  });

  it('reconnects automatically after the broker restarts and re-subscribes exactly once', async () => {
    broker = await startBroker();
    const port = broker.port;
    app = await startTestApp({ MQTT_BROKER_URL: broker.url });
    await app.app.services.mqtt.waitForConnection(5_000);

    await broker.close();
    await waitFor(() => !app!.app.services.mqtt.isConnected(), 5_000, 20, 'disconnect');

    broker = await startBroker({ port });
    await waitFor(() => app!.app.services.mqtt.isConnected(), 10_000, 50, 'reconnect');
    await waitFor(() => app!.app.services.subscriptions.list().every((s) => s.status === 'active'), 5_000);
    expect(app.app.services.mqtt.getStatus().reconnectCount).toBeGreaterThanOrEqual(1);

    // Each topic subscribed exactly once on the new connection (no duplicate registration).
    const clientId = app.env.MQTT_CLIENT_ID!;
    const topics = broker.subscribeEvents.filter((e) => e.clientId === clientId).flatMap((e) => e.topics);
    expect([...topics].sort()).toEqual(['devices/+/status', 'devices/+/telemetry', 'sensors/+/data']);

    // Messages flow again after the reconnect.
    const pub = await publisher(broker.url);
    await pub.publishAsync('devices/R1/telemetry', JSON.stringify({ temperature: 20 }), { qos: 1 });
    await pub.endAsync();
    await waitFor(async () => (await countRows('mqtt_messages', "device_id = 'R1'")) === 1, 10_000);
  });

  it('ignores a duplicate start request (single connection per process)', async () => {
    broker = await startBroker();
    app = await startTestApp({ MQTT_BROKER_URL: broker.url });
    await app.app.services.mqtt.waitForConnection(5_000);
    const first = app.app.services.mqtt.getClient();
    const again = app.app.services.mqtt.start({ onMessage: () => undefined, onQos2Publish: () => undefined, onQos2Release: () => undefined });
    expect(again).toBe(first);
    expect(broker.connectedClients.filter((c) => c === app!.env.MQTT_CLIENT_ID)).toHaveLength(1);
  });
});
