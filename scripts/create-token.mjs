/**
 * Creates an API / WebSocket access token (HS256 JWT signed with API_AUTH_SECRET).
 *
 *   npm run token -- --sub frontend-app --role viewer --expires 30d
 *   npm run token -- --sub ops-admin   --role admin  --expires 12h
 *   npm run token -- --sub prometheus  --role metrics --expires 365d
 *
 * Roles: viewer (read data + WebSocket), admin (also device / subscription management),
 * metrics (Prometheus /api/metrics only). Plain JavaScript so it also works on production
 * installs without dev dependencies.
 */
import 'dotenv/config';
import { parseArgs } from 'node:util';
import { createSigner } from 'fast-jwt';

const ROLES = ['viewer', 'admin', 'metrics'];
const { values } = parseArgs({
  options: {
    sub: { type: 'string' },
    role: { type: 'string', default: 'viewer' },
    expires: { type: 'string', default: '30d' },
  },
});

const fail = (msg) => {
  console.error(msg);
  process.exit(1);
};

const secret = process.env.API_AUTH_SECRET;
if (!secret || secret.length < 32) fail('API_AUTH_SECRET must be set (at least 32 characters) in the environment or .env');
if (!values.sub) fail('Usage: npm run token -- --sub <client-name> [--role viewer|admin|metrics] [--expires 30d]');
if (!ROLES.includes(values.role)) fail(`--role must be one of: ${ROLES.join(', ')}`);
const m = /^(\d+)([smhd])$/.exec(values.expires);
if (!m) fail('--expires must look like 30m, 12h or 30d');

const expiresIn = Number(m[1]) * { s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[m[2]];
const sign = createSigner({
  key: secret,
  algorithm: 'HS256',
  iss: process.env.JWT_ISSUER || 'mqtt-postgres-server',
  aud: process.env.JWT_AUDIENCE || 'mqtt-postgres-api',
  expiresIn,
});
console.log(sign({ sub: values.sub, role: values.role }));
console.error(`\nToken for "${values.sub}" (role: ${values.role}) expires ${new Date(Date.now() + expiresIn).toISOString()}`);
