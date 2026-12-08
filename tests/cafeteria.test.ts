import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { MqttClient } from 'mqtt';
import { api, publisher, query, resetDatabase, startTestApp, type TestApp } from './helpers/app.js';
import { startBroker, type TestBroker } from './helpers/broker.js';
import { waitFor } from './helpers/wait.js';

const DEVICE = 'CAFE-1';

/** Inserts a parent mqtt_messages row and returns its id (BMS rows reference it). */
async function message(at: string): Promise<string> {
  const id = randomUUID();
  await query(
    `INSERT INTO mqtt_messages (id, topic, device_id, raw_payload, payload_format, payload_size, qos, received_at, processing_status)
     VALUES ($1, 'devices/${DEVICE}/telemetry', $2, '{}', 'json', 2, 1, $3, 'processed')`,
    [id, DEVICE, at],
  );
  return id;
}

async function occupancy(at: string, total: number, entrances: Record<string, [number, number]> = {}) {
  const id = await message(at);
  await query('INSERT INTO cafeteria_occupancy (message_id, device_id, total_occupancy, recorded_at) VALUES ($1, $2, $3, $4)', [id, DEVICE, total, at]);
  for (const [entrance, [countIn, countOut]] of Object.entries(entrances)) {
    await query(
      'INSERT INTO entrance_counts (message_id, device_id, entrance, count_in, count_out, recorded_at) VALUES ($1, $2, $3, $4, $5, $6)',
      [id, DEVICE, entrance, countIn, countOut, at],
    );
  }
}

async function counters(at: string, queues: Record<string, [number, string]>) {
  const id = await message(at);
  for (const [counter, [queue, status]] of Object.entries(queues)) {
    await query(
      'INSERT INTO counter_status (message_id, device_id, counter, queue_count, status, recorded_at) VALUES ($1, $2, $3, $4, $5, $6)',
      [id, DEVICE, counter, queue, status, at],
    );
  }
}

const mainCafeteria = {
  name: 'Main Cafeteria - Block A',
  location: 'Building A',
  totalSeats: 450,
  deviceId: DEVICE,
  config: {
    entryGates: 2,
    queueCapacity: 10,
    counters: [
      { id: 'c1', name: 'Two Good' },
      { id: 'c2', name: 'Tandoor' },
      { id: 'c3', name: 'Salad Bar' },
    ],
    entrances: [{ key: 'CafeteriaEntry1', name: 'Main Gate' }],
    zones: [{ id: 'z1', name: 'Zone A', capacity: 450 }],
  },
};

describe('Cafeteria dashboard API', () => {
  let broker: TestBroker;
  let app: TestApp;
  let pub: MqttClient;
  let viewer: string;
  let admin: string;

  beforeAll(async () => {
    broker = await startBroker();
    await resetDatabase();
    app = await startTestApp({ MQTT_BROKER_URL: broker.url, STATS_TIMEZONE: 'Asia/Kolkata', AUTH_RATE_LIMIT_MAX: '1000' });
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

  const createCafeteria = async (body: object = mainCafeteria) => {
    const r = await api(app.baseUrl, '/api/cafeterias', { token: admin, method: 'POST', body });
    expect(r.status).toBe(201);
    return r.body.data as { id: string };
  };

  // ------------------------------------------------------------------ auth

  describe('auth', () => {
    it('registers a viewer, signs in and returns the user from /api/auth/me', async () => {
      const reg = await api(app.baseUrl, '/api/auth/register', {
        method: 'POST',
        body: { name: 'Asha', email: ' Asha@Example.com ', password: 'correct-horse' },
      });
      expect(reg.status).toBe(201);
      expect(reg.body.data).toMatchObject({ email: 'asha@example.com', name: 'Asha', role: 'viewer' });
      expect(JSON.stringify(reg.body)).not.toMatch(/correct-horse|scrypt/);

      const stored = await query<{ password_hash: string }>('SELECT password_hash FROM users');
      expect(stored[0]!.password_hash).toMatch(/^scrypt\$/);

      const dup = await api(app.baseUrl, '/api/auth/register', { method: 'POST', body: { name: 'A', email: 'asha@example.com', password: 'another-pass' } });
      expect(dup.status).toBe(409);

      const bad = await api(app.baseUrl, '/api/auth/login', { method: 'POST', body: { email: 'asha@example.com', password: 'wrong-password' } });
      expect(bad.status).toBe(401);
      expect(bad.body.error.code).toBe('INVALID_CREDENTIALS');
      const unknown = await api(app.baseUrl, '/api/auth/login', { method: 'POST', body: { email: 'nobody@example.com', password: 'whatever1' } });
      expect(unknown.status).toBe(401);

      const login = await api(app.baseUrl, '/api/auth/login', { method: 'POST', body: { email: 'ASHA@example.com', password: 'correct-horse' } });
      expect(login.status).toBe(200);
      expect(login.body.data.user).toMatchObject({ email: 'asha@example.com', role: 'viewer' });
      expect(Date.parse(login.body.data.expiresAt)).toBeGreaterThan(Date.now());
      const token = login.body.data.token as string;

      const me = await api(app.baseUrl, '/api/auth/me', { token });
      expect(me.status).toBe(200);
      expect(me.body.data).toMatchObject({ email: 'asha@example.com', name: 'Asha', role: 'viewer' });

      // A viewer may read cafeterias but not change them.
      expect((await api(app.baseUrl, '/api/cafeterias', { token })).status).toBe(200);
      expect((await api(app.baseUrl, '/api/cafeterias', { token, method: 'POST', body: mainCafeteria })).status).toBe(403);
    });

    it('validates registration input', async () => {
      const short = await api(app.baseUrl, '/api/auth/register', { method: 'POST', body: { name: 'A', email: 'a@example.com', password: 'short' } });
      expect(short.status).toBe(400);
      const email = await api(app.baseUrl, '/api/auth/register', { method: 'POST', body: { name: 'A', email: 'not-an-email', password: 'long-enough' } });
      expect(email.status).toBe(400);
    });

    it('requires a token for /api/auth/me and the cafeteria API', async () => {
      expect((await api(app.baseUrl, '/api/auth/me')).status).toBe(401);
      expect((await api(app.baseUrl, '/api/cafeterias')).status).toBe(401);
    });
  });

  // ------------------------------------------------------------------ CRUD

  describe('cafeteria CRUD', () => {
    it('creates, lists, updates and deletes cafeterias', async () => {
      const created = await createCafeteria();
      expect(created).toMatchObject({ name: mainCafeteria.name, totalSeats: 450, deviceId: DEVICE, config: { entryGates: 2 } });

      const list = await api(app.baseUrl, '/api/cafeterias', { token: viewer });
      expect(list.status).toBe(200);
      expect(list.body.data).toHaveLength(1);
      expect(list.body.data[0]).toMatchObject({ id: created.id, currentOccupancy: null, lastUpdatedAt: null });

      const patch = await api(app.baseUrl, `/api/cafeterias/${created.id}`, {
        token: admin,
        method: 'PATCH',
        body: { name: 'Renamed', totalSeats: 500, config: { ...mainCafeteria.config, entryGates: 3 } },
      });
      expect(patch.status).toBe(200);
      expect(patch.body.data).toMatchObject({ name: 'Renamed', totalSeats: 500, location: 'Building A', config: { entryGates: 3 } });

      const one = await api(app.baseUrl, `/api/cafeterias/${created.id}`, { token: viewer });
      expect(one.body.data.name).toBe('Renamed');

      const del = await api(app.baseUrl, `/api/cafeterias/${created.id}`, { token: admin, method: 'DELETE' });
      expect(del.status).toBe(204);
      expect((await api(app.baseUrl, `/api/cafeterias/${created.id}`, { token: viewer })).status).toBe(404);
      expect((await api(app.baseUrl, `/api/cafeterias/${created.id}`, { token: admin, method: 'DELETE' })).status).toBe(404);
    });

    it('rejects duplicate names (case-insensitive) and invalid input', async () => {
      const a = await createCafeteria();
      const b = await createCafeteria({ name: 'Second', totalSeats: 10 });
      expect((await api(app.baseUrl, '/api/cafeterias', { token: admin, method: 'POST', body: { name: 'main cafeteria - block a', totalSeats: 1 } })).status).toBe(409);
      const rename = await api(app.baseUrl, `/api/cafeterias/${b.id}`, { token: admin, method: 'PATCH', body: { name: 'MAIN CAFETERIA - BLOCK A' } });
      expect(rename.status).toBe(409);
      // Renaming a cafeteria to its own name (different case) is allowed.
      expect((await api(app.baseUrl, `/api/cafeterias/${a.id}`, { token: admin, method: 'PATCH', body: { name: 'MAIN cafeteria - block a' } })).status).toBe(200);

      const invalid = [
        { name: '', totalSeats: 1 },
        { name: 'X', totalSeats: -1 },
        { name: 'X', totalSeats: 1, deviceId: 'bad id!' },
        { name: 'X', totalSeats: 1, config: { counters: [{ name: 'A' }, { name: 'a' }] } },
        { name: 'X', totalSeats: 1, config: { counters: [{ name: 'A', sensorKey: 'has space' }] } },
      ];
      for (const body of invalid) {
        const r = await api(app.baseUrl, '/api/cafeterias', { token: admin, method: 'POST', body });
        expect(r.status, JSON.stringify(body)).toBe(400);
      }
      expect((await api(app.baseUrl, '/api/cafeterias/not-a-uuid', { token: viewer })).status).toBe(400);
      expect((await api(app.baseUrl, `/api/cafeterias/${a.id}`, { token: admin, method: 'PATCH', body: {} })).status).toBe(400);
    });
  });

  // ------------------------------------------------------------------ live

  describe('live data', () => {
    it('serves the latest readings ingested from MQTT', async () => {
      const caf = await createCafeteria();
      await pub.publishAsync(
        `devices/${DEVICE}/telemetry`,
        JSON.stringify({ TwoGoodQ: 7, TandoorQ: 15, ComboQ: 1, TwoGoodT: '10 Mins', TandoorT: 'Ready to Serve', ComboT: '5 Mins' }),
        { qos: 1 },
      );
      await pub.publishAsync(
        `devices/${DEVICE}/telemetry`,
        JSON.stringify({ Total_Occupancy: 216, CafeteriaEntry1_in: 3318, CafeteriaEntry1_out: 3102, CafeteriaEntry2_in: 10, CafeteriaEntry2_out: 10 }),
        { qos: 1 },
      );
      await waitFor(async () => (await query('SELECT 1 FROM cafeteria_occupancy')).length === 1 && (await query('SELECT 1 FROM counter_status')).length === 3, 15_000);

      const r = await api(app.baseUrl, `/api/cafeterias/${caf.id}/live`, { token: viewer });
      expect(r.status).toBe(200);
      const live = r.body.data;
      expect(live).toMatchObject({ cafeteriaId: caf.id, deviceId: DEVICE, currentOccupancy: 216, stale: false, queueCapacity: 10 });
      // Configured counters, in configuration order; a configured counter without data has nulls.
      expect(live.counters).toEqual([
        expect.objectContaining({ id: 'c1', name: 'Two Good', sensorKey: 'TwoGood', queue: 7, status: '10 Mins', load: 70 }),
        expect.objectContaining({ id: 'c2', name: 'Tandoor', sensorKey: 'Tandoor', queue: 15, status: 'Ready to Serve', load: 100 }),
        expect.objectContaining({ id: 'c3', name: 'Salad Bar', queue: null, status: null, load: null, recordedAt: null }),
      ]);
      expect(live.entrances).toEqual([
        expect.objectContaining({ key: 'CafeteriaEntry1', name: 'Main Gate', totalIn: 3318, totalOut: 3102 }),
        expect.objectContaining({ key: 'CafeteriaEntry2', name: 'Cafeteria Entry 2', totalIn: 10, totalOut: 10 }),
      ]);

      const list = await api(app.baseUrl, '/api/cafeterias', { token: viewer });
      expect(list.body.data[0]).toMatchObject({ currentOccupancy: 216 });
      expect(list.body.data[0].lastUpdatedAt).toBeTruthy();
    });

    it('lists every reported counter when none are configured', async () => {
      const caf = await createCafeteria({ name: 'Auto', totalSeats: 50, deviceId: DEVICE });
      await counters('2026-12-01T08:00:00Z', { GlobalKitchen: [3, '5 Mins'], UttarDakshin: [0, 'Ready to Serve'] });
      const live = (await api(app.baseUrl, `/api/cafeterias/${caf.id}/live`, { token: viewer })).body.data;
      expect(live.counters.map((c: { name: string }) => c.name)).toEqual(['Global Kitchen', 'Uttar Dakshin']);
      expect(live.counters[0]).toMatchObject({ queue: 3, load: 15 }); // default queue capacity 20
      expect(live.stale).toBe(true); // reading is old
    });

    it('returns an empty snapshot for a cafeteria without a device', async () => {
      const caf = await createCafeteria({ name: 'Unmapped', totalSeats: 50, config: { counters: [{ name: 'Tea' }] } });
      const live = (await api(app.baseUrl, `/api/cafeterias/${caf.id}/live`, { token: viewer })).body.data;
      expect(live).toMatchObject({ deviceId: null, currentOccupancy: null, stale: true, entrances: [] });
      expect(live.counters).toEqual([expect.objectContaining({ name: 'Tea', queue: null })]);
      const h = await api(app.baseUrl, `/api/cafeterias/${caf.id}/occupancy/history?start=2026-12-07T00:00:00Z&end=2026-12-08T00:00:00Z`, { token: viewer });
      expect(h.body.data).toEqual([]);
    });
  });

  // ------------------------------------------------------------------ history

  describe('history', () => {
    // 08:00–10:00 IST on 2026-12-07 = 02:30–04:30 UTC.
    const range = 'start=2026-12-07T08:00:00%2B05:30&end=2026-12-07T10:00:00%2B05:30';

    it('buckets occupancy by IST hour with average, minimum, maximum and count', async () => {
      const caf = await createCafeteria();
      await occupancy('2026-12-07T07:59:00+05:30', 999); // before the range
      await occupancy('2026-12-07T08:05:00+05:30', 100);
      await occupancy('2026-12-07T08:20:00+05:30', 200);
      await occupancy('2026-12-07T08:59:59+05:30', 300);
      await occupancy('2026-12-07T09:10:00+05:30', 50);
      await occupancy('2026-12-07T10:30:00+05:30', 999); // after the range

      const r = await api(app.baseUrl, `/api/cafeterias/${caf.id}/occupancy/history?${range}&interval=1h`, { token: viewer });
      expect(r.status).toBe(200);
      expect(r.body.data).toEqual([
        { timestamp: '2026-12-07T02:30:00.000Z', totalOccupancy: 200, min: 100, max: 300, count: 3 },
        { timestamp: '2026-12-07T03:30:00.000Z', totalOccupancy: 50, min: 50, max: 50, count: 1 },
      ]);

      const q = await api(app.baseUrl, `/api/cafeterias/${caf.id}/occupancy/history?${range}&interval=15m`, { token: viewer });
      expect(q.body.data.map((b: { timestamp: string; count: number }) => [b.timestamp, b.count])).toEqual([
        ['2026-12-07T02:30:00.000Z', 1],
        ['2026-12-07T02:45:00.000Z', 1],
        ['2026-12-07T03:15:00.000Z', 1],
        ['2026-12-07T03:30:00.000Z', 1],
      ]);
    });

    it('aggregates counter queues per bucket', async () => {
      const caf = await createCafeteria();
      await counters('2026-12-07T08:10:00+05:30', { TwoGood: [2, '5 Mins'], Tandoor: [1, 'Ready to Serve'] });
      await counters('2026-12-07T08:30:00+05:30', { TwoGood: [4, '10 Mins'], Tandoor: [1, 'Ready to Serve'] });
      await counters('2026-12-07T08:50:00+05:30', { TwoGood: [7, '10 Mins'], Tandoor: [1, 'Ready to Serve'] });
      await counters('2026-12-07T09:15:00+05:30', { TwoGood: [0, 'Ready to Serve'] });

      const r = await api(app.baseUrl, `/api/cafeterias/${caf.id}/counters/history?${range}`, { token: viewer });
      expect(r.status).toBe(200);
      expect(r.body.data.counters).toEqual([
        { key: 'Tandoor', name: 'Tandoor' },
        { key: 'TwoGood', name: 'Two Good' },
      ]);
      expect(r.body.data.buckets).toEqual([
        {
          timestamp: '2026-12-07T02:30:00.000Z',
          values: { Tandoor: { avg: 1, min: 1, max: 1, count: 3 }, TwoGood: { avg: 4.33, min: 2, max: 7, count: 3 } },
        },
        { timestamp: '2026-12-07T03:30:00.000Z', values: { TwoGood: { avg: 0, min: 0, max: 0, count: 1 } } },
      ]);
    });

    it('ignores glitch queue readings above MAX_VALID_QUEUE (default 100) in history and live data', async () => {
      const caf = await createCafeteria({ name: 'Glitch', totalSeats: 50, deviceId: DEVICE });
      await counters('2026-12-07T08:10:00+05:30', { TwoGood: [4, '5 Mins'], Woker: [2, '5 Mins'] });
      await counters('2026-12-07T08:20:00+05:30', { TwoGood: [6, '5 Mins'], Woker: [333, '5 Mins'] });

      const r = await api(app.baseUrl, `/api/cafeterias/${caf.id}/counters/history?${range}`, { token: viewer });
      expect(r.body.data.buckets[0].values.Woker).toEqual({ avg: 2, min: 2, max: 2, count: 1 });
      expect(r.body.data.buckets[0].values.TwoGood).toEqual({ avg: 5, min: 4, max: 6, count: 2 });

      const live = (await api(app.baseUrl, `/api/cafeterias/${caf.id}/live`, { token: viewer })).body.data;
      const woker = live.counters.find((c: { sensorKey: string }) => c.sensorKey === 'Woker');
      expect(woker).toMatchObject({ queue: null, load: null, status: '5 Mins' });
    });

    it('turns cumulative entrance counters into flows, including the reading before the range and counter resets', async () => {
      const caf = await createCafeteria();
      await occupancy('2026-12-07T07:50:00+05:30', 10, { CafeteriaEntry1: [100, 90], CafeteriaEntry2: [50, 50] });
      await occupancy('2026-12-07T08:10:00+05:30', 20, { CafeteriaEntry1: [110, 92], CafeteriaEntry2: [50, 50] });
      await occupancy('2026-12-07T08:50:00+05:30', 30, { CafeteriaEntry1: [125, 100], CafeteriaEntry2: [53, 51] });
      await occupancy('2026-12-07T09:05:00+05:30', 5, { CafeteriaEntry1: [5, 3], CafeteriaEntry2: [55, 51] }); // Entry1 counter reset

      const r = await api(app.baseUrl, `/api/cafeterias/${caf.id}/entrances/history?${range}`, { token: viewer });
      expect(r.status).toBe(200);
      expect(r.body.data.entrances).toEqual([
        { key: 'CafeteriaEntry1', name: 'Main Gate' },
        { key: 'CafeteriaEntry2', name: 'Cafeteria Entry 2' },
      ]);
      expect(r.body.data.buckets).toEqual([
        { timestamp: '2026-12-07T02:30:00.000Z', values: { CafeteriaEntry1: { in: 25, out: 10 }, CafeteriaEntry2: { in: 3, out: 1 } } },
        { timestamp: '2026-12-07T03:30:00.000Z', values: { CafeteriaEntry1: { in: 5, out: 3 }, CafeteriaEntry2: { in: 2, out: 0 } } },
      ]);
    });

    it('does not count sensor jitter (duplicate timestamps with lower values) as traffic', async () => {
      const caf = await createCafeteria();
      // Real sensor behaviour: two messages share a timestamp and one carries a slightly lower value.
      await occupancy('2026-12-07T08:00:10+05:30', 1, { CafeteriaEntry1: [366, 300] });
      await occupancy('2026-12-07T08:00:15+05:30', 1, { CafeteriaEntry1: [369, 300] });
      await occupancy('2026-12-07T08:00:15+05:30', 1, { CafeteriaEntry1: [366, 300] });
      await occupancy('2026-12-07T08:00:20+05:30', 1, { CafeteriaEntry1: [369, 301] });
      await occupancy('2026-12-07T08:00:25+05:30', 1, { CafeteriaEntry1: [367, 301] });
      await occupancy('2026-12-07T08:00:30+05:30', 1, { CafeteriaEntry1: [372, 302] });

      const r = await api(app.baseUrl, `/api/cafeterias/${caf.id}/entrances/history?${range}`, { token: viewer });
      expect(r.body.data.buckets).toEqual([
        { timestamp: '2026-12-07T02:30:00.000Z', values: { CafeteriaEntry1: { in: 6, out: 2 } } },
      ]);
    });

    it('validates the range and interval', async () => {
      const caf = await createCafeteria();
      const base = `/api/cafeterias/${caf.id}/occupancy/history`;
      const reversed = await api(app.baseUrl, `${base}?start=2026-12-07T10:00:00Z&end=2026-12-07T08:00:00Z`, { token: viewer });
      expect(reversed.status).toBe(400);
      expect(reversed.body.error.code).toBe('INVALID_RANGE');
      expect((await api(app.baseUrl, `${base}?start=2026-01-01T00:00:00Z&end=2026-12-01T00:00:00Z`, { token: viewer })).status).toBe(400);
      expect((await api(app.baseUrl, `${base}?start=2026-11-01T00:00:00Z&end=2026-12-01T00:00:00Z&interval=1m`, { token: viewer })).status).toBe(400);
      expect((await api(app.baseUrl, `${base}?start=2026-12-07T08:00:00Z&end=2026-12-07T09:00:00Z&interval=7m`, { token: viewer })).status).toBe(400);
      expect((await api(app.baseUrl, `${base}?start=yesterday&end=2026-12-07T09:00:00Z`, { token: viewer })).status).toBe(400);
      expect((await api(app.baseUrl, `${base}?end=2026-12-07T09:00:00Z`, { token: viewer })).status).toBe(400);
      const missing = `/api/cafeterias/${randomUUID()}/occupancy/history?start=2026-12-07T08:00:00Z&end=2026-12-07T09:00:00Z`;
      expect((await api(app.baseUrl, missing, { token: viewer })).status).toBe(404);
    });
  });
});
