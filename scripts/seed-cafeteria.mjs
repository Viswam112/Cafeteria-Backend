/**
 * Creates a cafeteria mapped to a BMS sensor device, unless one with that name exists.
 * The counter list is taken from the device's most recent counter-status message, so the
 * dashboard shows exactly the counters the sensor reports.
 *
 *   npm run seed:cafeteria -- --name "Main Cafeteria - Block A" --location "Building A, Ground Floor" \
 *     --seats 782 --device Cafeteria_Counter_Status
 *
 * Uses DATABASE_URL from the environment or .env.
 */
import 'dotenv/config';
import { parseArgs } from 'node:util';
import pg from 'pg';

const { values } = parseArgs({
  options: {
    name: { type: 'string' },
    location: { type: 'string', default: '' },
    seats: { type: 'string' },
    device: { type: 'string' },
    'queue-capacity': { type: 'string', default: '20' },
  },
});

const fail = (msg) => {
  console.error(msg);
  process.exit(1);
};

const seats = Number(values.seats);
if (!values.name || !values.device || !Number.isInteger(seats) || seats < 0) {
  fail('Usage: npm run seed:cafeteria -- --name <name> --seats <n> --device <deviceId> [--location <text>] [--queue-capacity 20]');
}
if (!process.env.DATABASE_URL) fail('DATABASE_URL must be set in the environment or .env');

const humanize = (key) =>
  key.replace(/[_-]+/g, ' ').replace(/([a-z])([A-Z])/g, '$1 $2').replace(/([A-Za-z])(\d)/g, '$1 $2').replace(/\s+/g, ' ').trim();

const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
await client.connect();
try {
  const existing = await client.query('SELECT id FROM cafeterias WHERE lower(name) = lower($1)', [values.name]);
  if (existing.rows.length) {
    console.log(`Cafeteria "${values.name}" already exists (${existing.rows[0].id}); nothing to do.`);
    process.exit(0);
  }
  const counters = await client.query(
    `SELECT counter FROM counter_status
     WHERE message_id = (SELECT message_id FROM counter_status WHERE device_id = $1 ORDER BY recorded_at DESC, id DESC LIMIT 1)
     ORDER BY id`,
    [values.device],
  );
  const entrances = await client.query(
    `SELECT entrance FROM entrance_counts
     WHERE message_id = (SELECT message_id FROM entrance_counts WHERE device_id = $1 ORDER BY recorded_at DESC, id DESC LIMIT 1)
     ORDER BY entrance`,
    [values.device],
  );
  if (!counters.rows.length) console.warn(`No counter data from device "${values.device}" yet; the cafeteria is created without counters.`);
  const config = {
    entryGates: entrances.rows.length,
    exitGates: entrances.rows.length,
    layout: 'Standard',
    queueCapacity: Number(values['queue-capacity']) || 20,
    counters: counters.rows.map(({ counter }) => ({ id: counter.toLowerCase(), name: humanize(counter), sensorKey: counter })),
    entrances: entrances.rows.map(({ entrance }) => ({ key: entrance, name: humanize(entrance) })),
    zones: [],
  };
  const { rows } = await client.query(
    `INSERT INTO cafeterias (id, name, location, total_seats, device_id, config, created_by, updated_at)
     VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, 'seed-script', now()) RETURNING id`,
    [values.name, values.location, seats, values.device, config],
  );
  console.log(`Created cafeteria "${values.name}" (${rows[0].id}) with ${config.counters.length} counters and ${config.entrances.length} entrances.`);
} finally {
  await client.end();
}
