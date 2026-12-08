/**
 * Creates a dashboard user, or resets the password / role of an existing one.
 *
 *   npm run user:create -- --email admin@example.com --name "Admin" --role admin
 *   npm run user:create -- --email ops@example.com --name "Ops" --role viewer --password "<at least 8 chars>"
 *
 * Without --password a random password is generated and printed once.
 * Uses DATABASE_URL from the environment or .env. Plain JavaScript (no build step needed).
 * The hash format matches src/services/auth.service.ts.
 */
import 'dotenv/config';
import { randomBytes, scryptSync } from 'node:crypto';
import { parseArgs } from 'node:util';
import pg from 'pg';

const { values } = parseArgs({
  options: {
    email: { type: 'string' },
    name: { type: 'string' },
    role: { type: 'string', default: 'viewer' },
    password: { type: 'string' },
  },
});

const fail = (msg) => {
  console.error(msg);
  process.exit(1);
};

const email = values.email?.trim().toLowerCase();
if (!email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) fail('Usage: npm run user:create -- --email <email> [--name <name>] [--role viewer|admin] [--password <password>]');
if (!['viewer', 'admin'].includes(values.role)) fail('--role must be viewer or admin');
if (values.password !== undefined && values.password.length < 8) fail('--password must be at least 8 characters');
if (!process.env.DATABASE_URL) fail('DATABASE_URL must be set in the environment or .env');

const generated = values.password === undefined;
const password = values.password ?? randomBytes(12).toString('base64url');
const params = { N: 16_384, r: 8, p: 1 };
const salt = randomBytes(16);
const key = scryptSync(password.normalize('NFKC'), salt, 64, { ...params, maxmem: 64 * 1024 * 1024 });
const hash = ['scrypt', params.N, params.r, params.p, salt.toString('base64'), key.toString('base64')].join('$');

const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
await client.connect();
try {
  const { rows } = await client.query(
    `INSERT INTO users (id, email, name, password_hash, role)
     VALUES (gen_random_uuid(), $1, $2, $3, $4)
     ON CONFLICT (email) DO UPDATE SET password_hash = EXCLUDED.password_hash, role = EXCLUDED.role,
       name = COALESCE(NULLIF($5, ''), users.name)
     RETURNING id, (xmax = 0) AS created`,
    [email, values.name?.trim() || email.split('@')[0], hash, values.role, values.name?.trim() ?? ''],
  );
  console.log(`${rows[0].created ? 'Created' : 'Updated'} ${values.role} user ${email}`);
  if (generated) console.log(`Password: ${password}`);
} finally {
  await client.end();
}
