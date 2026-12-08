# MQTT → PostgreSQL ingestion server

A Node.js / TypeScript backend that connects to an existing MQTT broker, subscribes to configurable
topics, stores every message from IoT devices in PostgreSQL, normalizes the telemetry, and serves the
data over a REST API and a WebSocket stream.

```
IoT devices ──► MQTT broker ──► MQTT consumer ──► durable spool ──► bounded queue ──► workers ──► PostgreSQL
                                (mqtt.js)         (local WAL)       (backpressure)    (batched           │
                                                                                       transactions)      │
                                                       REST API (Fastify) ◄───────────────────────────────┤
                                                       WebSocket /ws  ◄── events emitted after the commit ┘
```

Stack: Node.js 22+, TypeScript, Fastify 5, mqtt.js 5, Prisma 7 (`@prisma/adapter-pg`), PostgreSQL, Zod,
Pino, Swagger/OpenAPI, prom-client, Vitest.

---

## Contents

1. [Architecture](#1-architecture)
2. [Prerequisites](#2-prerequisites)
3. [PostgreSQL on Windows](#3-postgresql-on-windows)
4. [Configuration](#4-configuration)
5. [Install, migrate, run](#5-install-migrate-run)
6. [MQTT topics and device ids](#6-mqtt-topics-and-device-ids)
7. [Verifying that real data is received and stored](#7-verifying-that-real-data-is-received-and-stored)
8. [REST API](#8-rest-api)
9. [WebSocket (real-time frontend integration)](#9-websocket-real-time-frontend-integration)
10. [Reliability model](#10-reliability-model)
11. [Security](#11-security)
12. [Monitoring](#12-monitoring)
13. [Tests](#13-tests)
14. [Production deployment](#14-production-deployment)
15. [Troubleshooting](#15-troubleshooting)
16. [Known limitations](#16-known-limitations)

---

## 1. Architecture

| Layer | Files | Responsibility |
|---|---|---|
| Config | `src/config/env.ts`, `mqtt.config.ts`, `database.ts` | Validates every environment variable at startup (the process refuses to start if anything is missing or invalid); builds the MQTT and PostgreSQL clients |
| MQTT | `src/mqtt/mqtt.connection.ts` | One connection per process; reconnects with exponential backoff; tracks status; detects auth failures; closes gracefully |
| | `src/mqtt/mqtt.message-handler.ts` | Entry point for every message: captures topic, payload, QoS, retain flag and receive time, writes the message to the spool, hands it to the queue, and acknowledges the broker only after that |
| | `src/mqtt/mqtt.subscriber.ts`, `src/services/subscription.service.ts` | Topic subscriptions from `MQTT_TOPICS` plus runtime subscriptions stored in the database; re-applied once after every (re)connection |
| Ingestion | `src/ingest/spool.ts` | Local durable spool (write-ahead log) and dead-letter files |
| | `src/ingest/bounded-queue.ts` | Bounded in-memory queue with backpressure (the place to swap in Redis/BullMQ) |
| | `src/services/ingestion.service.ts` | Worker pool, batched transactions, retry with backoff, per-message fallback, dead-lettering, "persisted" events |
| Processing | `src/processors/payload.parser.ts` | Safe decoding of JSON / text / binary / empty payloads |
| | `src/processors/telemetry.normalizer.ts`, `payload.validator.ts` | Converts device-specific payloads into a consistent telemetry shape, with Zod range checks |
| | `src/processors/message.processor.ts` | Device id extraction, message type, deduplication key, processing status |
| Data | `src/repositories/*.ts` | Prisma / SQL access for messages, devices and telemetry |
| API | `src/routes/*.ts`, `src/middleware/*.ts`, `src/app.ts` | Fastify REST API, JWT auth and roles, structured errors, CORS, rate limits, Swagger |
| Real-time | `src/websocket/websocket.server.ts` | Authenticated WebSocket stream of committed messages |
| Lifecycle | `src/application.ts`, `src/server.ts`, `src/utils/shutdown.ts` | Wiring, startup order, graceful shutdown |

The MQTT consumer and the HTTP server are independent. If the broker is down the API keeps
working; if PostgreSQL is down, messages keep being received and are spooled until the database
comes back.

### Database schema (`prisma/schema.prisma`, migration `prisma/migrations/20261203103353_init`)

| Table | Purpose | Key columns |
|---|---|---|
| `mqtt_messages` | Every received message | `id` (UUIDv7, assigned on receipt), `topic`, `device_id`, `payload` JSONB (parsed JSON or NULL), `raw_payload` TEXT + `raw_encoding` (`utf8` or `base64` for binary; the original bytes can always be restored), `payload_format`, `payload_size`, `message_type`, `qos`, `retained`, `received_at`, `device_timestamp`, `processing_status`, `processing_error`, `dedup_key` (unique), `persist_attempts`, `created_at` |
| `devices` | Device registry | `device_id` (unique), `device_name`, `device_type`, `last_seen_at`, `connection_status`, `authorized`, `registration_source`, `metadata` JSONB |
| `device_telemetry` | Normalized readings (all optional) | `device_id`, `message_id` → `mqtt_messages.id` (cascade), `temperature`, `humidity`, `latitude`, `longitude`, `speed`, `battery_level`, `additional_data` JSONB, `recorded_at` |
| `mqtt_subscriptions` | Topics added at runtime through the API | `topic` (unique), `qos`, `enabled`, `created_by` |

Indexes: `(device_id, received_at DESC)`, `(topic, received_at DESC)`, `(received_at DESC)`,
`(device_timestamp)`, `(processing_status, received_at DESC)`, unique `dedup_key`; telemetry
`(device_id, recorded_at DESC)`, `(message_id)`, `(recorded_at DESC)`; devices `(last_seen_at DESC)`,
`(authorized)`.

`processing_status` values:

| Status | Meaning |
|---|---|
| `processed` | JSON parsed and normalized |
| `processed_with_warnings` | Stored and normalized, but some values were rejected (out of range, wrong type, implausible timestamp, device-id mismatch). Details are in `processing_error` |
| `raw_only` | Text, binary or empty payload, stored raw |
| `invalid_payload` | Looked like JSON but was malformed; stored raw |
| `unauthorized_device` / `unknown_device` | Stored, but no telemetry was normalized (see `DEVICE_REGISTRATION_MODE`) |
| `failed` | Storing the normalized telemetry failed; the original message was still stored |

---

## 2. Prerequisites

* **Node.js 22.12 or newer** (LTS). Download it from <https://nodejs.org> and check with `node -v`.
* **PostgreSQL 14 or newer** with a **UTF8** database. The service refuses to start on any other encoding.
* Network access to your MQTT broker, plus its credentials and CA certificate if it uses TLS.

## 3. PostgreSQL on Windows

PostgreSQL can be installed directly on Windows. Docker is not required.

1. Download the installer from <https://www.postgresql.org/download/windows/> and run it. Keep
   port 5432, set a password for the `postgres` superuser, and keep the default locale.
2. The installer registers a Windows service (for example `postgresql-x64-17`), so PostgreSQL starts
   automatically. Check it with `Get-Service postgresql*` in PowerShell.
3. Open **SQL Shell (psql)** from the Start menu, or run
   `& "C:\Program Files\PostgreSQL\17\bin\psql.exe" -U postgres`, then create the database and a
   **least-privilege application role**:

```sql
-- 1. application role (choose a strong password)
CREATE ROLE mqtt_app LOGIN PASSWORD 'CHANGE_ME';

-- 2. UTF8 database owned by the postgres admin, not by the app
CREATE DATABASE mqtt_database ENCODING 'UTF8' TEMPLATE template0;
\c mqtt_database

-- 3. privileges: the app may use the schema and read/write rows, but not drop or alter tables
GRANT CONNECT ON DATABASE mqtt_database TO mqtt_app;
GRANT USAGE ON SCHEMA public TO mqtt_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO mqtt_app;
```

Migrations need permission to create tables. Run them with an admin connection string (for
example `postgres`), and run the service itself with the `mqtt_app` role:

```powershell
$env:DATABASE_URL = "postgresql://postgres:ADMIN_PASSWORD@localhost:5432/mqtt_database"
npx prisma migrate deploy
Remove-Item Env:DATABASE_URL   # the service then uses mqtt_app from .env
```

If you already have a local PostgreSQL with other databases, nothing in this project touches them.
Only the database named in `DATABASE_URL` is used.

## 4. Configuration

```powershell
copy .env.example .env
notepad .env
```

All settings are documented in [.env.example](.env.example). The essential ones:

| Variable | Example | Notes |
|---|---|---|
| `DATABASE_URL` | `postgresql://mqtt_app:pw@localhost:5432/mqtt_database` | Required. URL-encode special characters in the password |
| `MQTT_BROKER_URL` | `mqtts://broker.example.com:8883` | Required. `mqtt://`, `mqtts://`, `ws://`, `wss://` |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | | Broker credentials |
| `MQTT_CLIENT_ID` | `mqtt-pg-ingestor-1` | Stable and unique per instance (needed for persistent sessions) |
| `MQTT_TOPICS` | `devices/+/telemetry,devices/+/status,sensors/#:0` | Comma-separated; optional `:qos` per topic |
| `MQTT_QOS` | `1` | Default QoS |
| `MQTT_CLEAN` | `false` | `false` = the broker queues messages while the service is offline |
| `MQTT_CA_FILE`, `MQTT_CERT_FILE`, `MQTT_KEY_FILE` | | TLS / mutual TLS |
| `API_AUTH_SECRET` | 48 random bytes | Required, at least 32 characters. Generate with `node -e "console.log(require('crypto').randomBytes(48).toString('base64url'))"` |
| `CORS_ORIGINS` | `http://localhost:5173` | Exact browser origins of your frontend |
| `DEVICE_REGISTRATION_MODE` | `manual` | `auto`, `manual` or `strict`; see [section 6](#6-mqtt-topics-and-device-ids) |
| `SPOOL_DIR` | `./data/spool` | Must be on persistent disk |

The service exits at startup with a list of problems if the configuration is invalid. It also
refuses to start if the database session time zone is not UTC or the database is not UTF8, because
either would silently corrupt data.

## 5. Install, migrate, run

Development:

```powershell
npm install
npx prisma generate
npx prisma migrate dev      # creates/updates tables in the database from DATABASE_URL
npm run dev                 # tsx watch, pretty logs
```

Production:

```powershell
npm ci
npm run build               # prisma generate + tsc  -> dist/
npx prisma migrate deploy   # applies pending migrations only, never resets data
npm start                   # node dist/server.js
```

Other scripts: `npm test`, `npm run typecheck`, `npm run token -- --sub <name> --role <role>`.

Use `prisma migrate deploy` (not `migrate dev`) against production databases. `migrate dev` may
offer to reset the database when it detects drift.

## 6. MQTT topics and device ids

**Adding topics.** Put them in `MQTT_TOPICS` and restart, or add them at runtime as an admin
(they are stored in `mqtt_subscriptions` and restored after restarts):

```bash
curl -X POST http://localhost:3000/api/mqtt/subscriptions \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"topic":"schoolkit/transport/+/location","qos":1}'

curl -X DELETE "http://localhost:3000/api/mqtt/subscriptions?topic=schoolkit%2Ftransport%2F%2B%2Flocation" \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

Use `MQTT_SUBSCRIPTION_ALLOWED_PREFIXES` to limit which topics admins may add. `$SYS/...` topics
are always refused.

**Device id resolution** (first match wins):

1. `DEVICE_ID_TOPIC_PATTERNS`, for example `schoolkit/transport/{deviceId}/location`.
2. The first `+` level of the matching subscription (`devices/+/telemetry` + `devices/BUS001/telemetry` → `BUS001`).
3. A payload field from `DEVICE_ID_PAYLOAD_FIELDS` (`deviceId`, `device_id`, `deviceID`).

The topic value wins over the payload, because broker ACLs can enforce topics but nothing
enforces payload contents. A mismatch is recorded as a warning. Ids must match `DEVICE_ID_REGEX`.

**Device authorization** (`DEVICE_REGISTRATION_MODE`):

| Mode | Unknown device sends a message |
|---|---|
| `auto` | Registered and authorized automatically |
| `manual` (default) | Registered as `discovered` with `authorized=false`. The message is stored with status `unauthorized_device`, but no telemetry is normalized and viewers cannot see the device. An admin approves it with `PATCH /api/devices/:id {"authorized": true}` |
| `strict` | Not registered. The message is stored with status `unknown_device`. Devices must be created with `POST /api/devices` |

A device that an admin blocked (`authorized=false`) stays blocked in every mode.

**Payloads supported.** The service accepts JSON objects, arrays, numbers, strings and booleans,
plain UTF-8 text, binary data and empty payloads. The normalizer recognizes common field names
and aliases, including in nested objects:

| Column | Recognized keys (case and `_`/`-` insensitive) |
|---|---|
| temperature | `temperature`, `temp`, `tempC`, ... |
| humidity | `humidity`, `hum`, `rh` |
| latitude / longitude | `latitude`/`lat`, `longitude`/`lon`/`lng`/`long`, GeoJSON `{"type":"Point","coordinates":[lng,lat]}` |
| speed | `speed`, `velocity`, `spd` |
| battery_level | `battery`, `batteryLevel`, `batt`, `soc`, `battery: {"level": 92}` |
| recorded_at / device_timestamp | `timestamp`, `ts`, `time`, `datetime`, ... as ISO-8601 or epoch seconds/ms |

Nested containers such as `data`, `gps`, `location`, `sensors` and `battery` are searched. Arrays
of readings (for example `readings: [...]`) produce one telemetry row each. A scalar payload on a
topic like `sensors/S1/temperature` is mapped to that field. All other fields are kept in
`additional_data`, and the full original payload is always in `mqtt_messages`.

## 7. Verifying that real data is received and stored

1. Start the server and check that the log shows `MQTT connection established` and one
   `MQTT subscription active` line per topic.
2. Check health: `curl http://localhost:3000/api/health` should return
   `"status":"ok"` with `mqtt.connected` and `database.connected` both `true`.
3. Let your devices publish, or publish a test message yourself with the CLI that ships with mqtt.js:

```powershell
npx mqtt pub -h broker.example.com -p 8883 --protocol mqtts -u USER -P PASS -q 1 `
  -t devices/BUS001/telemetry `
  -m '{"deviceId":"BUS001","latitude":17.385,"longitude":78.486,"speed":35.5,"timestamp":"2026-12-03T10:30:00Z"}'
```

4. Query PostgreSQL directly (`psql -U postgres -d mqtt_database`):

```sql
-- latest messages
SELECT received_at, topic, device_id, processing_status, left(raw_payload, 80) AS raw
FROM mqtt_messages ORDER BY received_at DESC LIMIT 20;

-- messages per device in the last hour
SELECT device_id, count(*) FROM mqtt_messages
WHERE received_at > now() - interval '1 hour' GROUP BY device_id ORDER BY 2 DESC;

-- normalized telemetry for one device
SELECT recorded_at, latitude, longitude, speed, temperature, battery_level, additional_data
FROM device_telemetry WHERE device_id = 'BUS001' ORDER BY recorded_at DESC LIMIT 20;

-- device registry and liveness
SELECT device_id, authorized, connection_status, last_seen_at FROM devices ORDER BY last_seen_at DESC NULLS LAST;

-- problems: malformed payloads, rejected values, failures
SELECT received_at, topic, processing_status, processing_error
FROM mqtt_messages WHERE processing_status NOT IN ('processed', 'raw_only')
ORDER BY received_at DESC LIMIT 50;

-- restore the exact original bytes of a binary message
SELECT CASE raw_encoding WHEN 'base64' THEN decode(raw_payload, 'base64') ELSE convert_to(raw_payload, 'UTF8') END
FROM mqtt_messages WHERE id = '...';
```

5. Through the API: `GET /api/mqtt/statistics` and `GET /api/devices/BUS001/latest` (see below).

## 8. REST API

Interactive documentation (OpenAPI / Swagger UI) is available at **`/docs`**, enabled by default
outside production (`SWAGGER_ENABLED`).

### Authentication

Every endpoint except health requires `Authorization: Bearer <JWT>`. Create tokens with:

```powershell
npm run token -- --sub frontend-app --role viewer --expires 30d
npm run token -- --sub ops-admin    --role admin  --expires 12h
npm run token -- --sub prometheus   --role metrics --expires 365d
```

| Role | Can access |
|---|---|
| `viewer` | Messages, authorized devices, telemetry, statistics, subscription list, WebSocket |
| `admin` | Everything `viewer` can, plus unauthorized devices, device registration and updates, and adding or removing subscriptions |
| `metrics` | `/api/metrics` only |

Rotating `API_AUTH_SECRET` invalidates every issued token.

### Endpoints

| Method & path | Role | Description |
|---|---|---|
| `GET /api/health` | public | Status of the service, MQTT and PostgreSQL; uptime; timestamp. Always 200 while the process is alive |
| `GET /api/health/ready` | public | 200 only when MQTT and PostgreSQL are both connected, otherwise 503 (for load balancers) |
| `GET /api/mqtt/messages` | viewer | Query: `page`, `limit` (≤500), `deviceId`, `topic` (exact or `prefix/#`), `startDate`, `endDate`, `processingStatus`, `includeRaw` |
| `GET /api/mqtt/messages/:id` | viewer | One message, including `rawPayload` and its telemetry rows |
| `GET /api/mqtt/statistics` | viewer | Counts, today's messages, active/inactive devices, MQTT status, last message time, runtime counters |
| `GET /api/mqtt/subscriptions` | viewer | Configured topics and their state |
| `POST /api/mqtt/subscriptions` | admin | `{ "topic": "...", "qos": 1 }` |
| `DELETE /api/mqtt/subscriptions?topic=...` | admin | Removes a runtime subscription |
| `GET /api/devices` | viewer | Query: `page`, `limit`, `search`, `connectionStatus`; admins also get `authorized` |
| `POST /api/devices` | admin | Register: `{ "deviceId", "deviceName?", "deviceType?", "authorized?", "metadata?" }` |
| `PATCH /api/devices/:deviceId` | admin | Authorize or block, rename, set metadata |
| `GET /api/devices/:deviceId` | viewer | Device details |
| `GET /api/devices/:deviceId/messages` | viewer | Paginated messages from the device |
| `GET /api/devices/:deviceId/telemetry` | viewer | Paginated normalized telemetry (`startDate`, `endDate`) |
| `GET /api/devices/:deviceId/latest` | viewer | Latest message, latest telemetry row, and the last known value of each metric |
| `GET /api/metrics` | metrics | Prometheus metrics |

### Cafeteria dashboard API

Used by the cafeteria dashboard (`../cafeteria-frontend`). A cafeteria is a row in `cafeterias` mapped
to a sensor `deviceId`; its live and historical figures are read from that device's rows in
`counter_status`, `cafeteria_occupancy` and `entrance_counts`.

| Endpoint | Role | Description |
|---|---|---|
| `POST /api/auth/login` | public | `{ email, password }` → `{ token, expiresAt, user }`. Rate-limited (`AUTH_RATE_LIMIT_MAX` per IP per minute) |
| `POST /api/auth/register` | public | `{ name, email, password (≥ 8) }` → a **viewer** account. Disabled with `AUTH_REGISTRATION_ENABLED=false` |
| `GET /api/auth/me` | viewer | The signed-in user |
| `GET /api/cafeterias` | viewer | All cafeterias with their latest occupancy |
| `POST /api/cafeterias` | admin | `{ name, location?, totalSeats, deviceId?, config? }`. `config.counters: [{ id?, name, sensorKey? }]` (sensor key defaults to the name without spaces, e.g. "Two Good" → `TwoGoodQ`/`TwoGoodT`), `config.entrances: [{ key, name }]`, `config.queueCapacity` (queue length = 100 % load, default 20); other layout fields are stored as given |
| `GET / PATCH / DELETE /api/cafeterias/:id` | viewer / admin / admin | Read, update, delete (sensor data is kept) |
| `GET /api/cafeterias/:id/live` | viewer | Latest occupancy, each counter's queue / status / load %, entrance totals, `stale` flag |
| `GET /api/cafeterias/:id/occupancy/history` | viewer | `start`, `end` (ISO-8601), `interval` (`1m 5m 15m 30m 1h 1d`, default `1h`) → buckets `{ timestamp, totalOccupancy (avg), min, max, count }` |
| `GET /api/cafeterias/:id/counters/history` | viewer | Same query → per-counter queue `{ avg, min, max, count }` per bucket |
| `GET /api/cafeterias/:id/entrances/history` | viewer | Same query → people in / out per entrance per bucket |

Hour and day buckets are aligned to `STATS_TIMEZONE`. A request may cover at most 92 days and 10,000
buckets. Entrance sensors report **cumulative** counters; the API turns them into flows using the
increase of the running maximum (so duplicate messages with slightly lower values are not counted),
and treats a drop below half of the previous value as a counter reset. Counter queue readings below 0 or
above `MAX_VALID_QUEUE` (default 100) are sensor glitches: history leaves them out and `/live` reports
that counter's queue as `null` until the next valid reading.

Setup:

```powershell
npx prisma migrate deploy                     # creates cafeterias + users
npm run user:create -- --email admin@example.com --name "Admin" --role admin   # prints a generated password
npm run seed:cafeteria -- --name "Main Cafeteria - Block A" --location "Building A" --seats 782 --device Cafeteria_Counter_Status
```

`seed:cafeteria` reads the counter and entrance names from the device's latest messages.

### Examples

```http
GET /api/mqtt/messages?deviceId=BUS001&page=1&limit=2
Authorization: Bearer eyJ...
```

```json
{
  "data": [
    {
      "id": "01a23b9a-5cf9-7453-9975-e4fd45fab1d7",
      "topic": "devices/BUS001/telemetry",
      "deviceId": "BUS001",
      "payload": { "deviceId": "BUS001", "latitude": 17.385, "longitude": 78.486, "speed": 35.5, "timestamp": "2026-12-03T10:30:00Z" },
      "rawEncoding": "utf8",
      "payloadFormat": "json",
      "payloadSize": 105,
      "messageType": "telemetry",
      "qos": 1,
      "retained": false,
      "receivedAt": "2026-12-03T11:11:41.913Z",
      "deviceTimestamp": "2026-12-03T10:30:00.000Z",
      "processingStatus": "processed",
      "processingError": null,
      "persistAttempts": 1,
      "createdAt": "2026-12-03T11:11:41.937Z"
    }
  ],
  "pagination": { "page": 1, "limit": 2, "total": 1, "totalPages": 1 }
}
```

```http
GET /api/devices/BUS001/latest
```

```json
{
  "data": {
    "device": { "deviceId": "BUS001", "connectionStatus": "online", "authorized": true, "lastSeenAt": "2026-12-03T11:11:41.913Z", "...": "..." },
    "latestMessage": { "...": "..." },
    "latestTelemetry": { "latitude": 17.385, "longitude": 78.486, "speed": 35.5, "temperature": null, "recordedAt": "2026-12-03T10:30:00.000Z", "...": "..." },
    "lastKnownValues": {
      "latitude": { "value": 17.385, "recordedAt": "2026-12-03T10:30:00.000Z" },
      "longitude": { "value": 78.486, "recordedAt": "2026-12-03T10:30:00.000Z" },
      "speed": { "value": 35.5, "recordedAt": "2026-12-03T10:30:00.000Z" }
    }
  }
}
```

```http
GET /api/mqtt/statistics
```

```json
{
  "data": {
    "totalMessages": 5, "successfullyPersistedMessages": 5, "successfullyProcessedMessages": 4,
    "failedMessages": 1, "unauthorizedDeviceMessages": 0,
    "messagesByStatus": { "processed": 4, "invalid_payload": 1 },
    "messagesToday": 5, "todayTimezone": "Asia/Kolkata",
    "totalDevices": 4, "authorizedDevices": 4, "activeDevices": 4, "inactiveDevices": 0,
    "lastMessageReceivedAt": "2026-12-03T11:11:49.913Z",
    "mqtt": { "connected": true, "state": "connected", "reconnectCount": 0, "lastConnectedAt": "2026-12-03T11:11:29.243Z" },
    "runtime": { "receivedSinceStart": 5, "persistedSinceStart": 5, "duplicatesSinceStart": 0,
                 "deadLetteredSinceStart": 0, "databaseErrorsSinceStart": 0, "queueDepth": 0,
                 "lastPersistedAt": "2026-12-03T11:11:49.957Z" },
    "generatedAt": "2026-12-03T11:11:52.400Z"
  }
}
```

Errors always use the same shape. Internal exception details are never returned to clients; use the
`requestId` to find the full error in the server logs:

```json
{ "error": { "statusCode": 400, "code": "VALIDATION_ERROR", "message": "Request validation failed",
             "details": [{ "location": "querystring", "path": "limit", "message": "Too big: expected number to be <=500" }] },
  "requestId": "01a23b9b-..." }
```

Error codes: `VALIDATION_ERROR` 400, `UNAUTHORIZED` 401, `FORBIDDEN` 403, `NOT_FOUND` 404,
`ALREADY_EXISTS` / `ALREADY_SUBSCRIBED` / `STATIC_SUBSCRIPTION` 409, `RATE_LIMITED` 429,
`INTERNAL_ERROR` 500.

## 9. WebSocket (real-time frontend integration)

Connect to `ws://host:3000/ws?token=<JWT>` (use `wss://` behind TLS). Browsers cannot set headers on
WebSocket connections, so the token goes in the query string. Server logs redact it.

```js
const ws = new WebSocket(`wss://api.example.com/ws?token=${token}`);
ws.onopen = () => ws.send(JSON.stringify({
  action: 'subscribe',
  deviceIds: ['BUS001'],               // by device
  topics: ['schoolkit/transport/#'],   // and/or MQTT topic filters ('#' = everything)
}));
ws.onmessage = (e) => {
  const msg = JSON.parse(e.data);
  if (msg.event === 'mqtt_message') updateMap(msg.data);
};
// {"action":"unsubscribe", ...}   {"action":"ping"}
```

Event sent **only after PostgreSQL has committed the message**:

```json
{
  "event": "mqtt_message",
  "data": {
    "messageId": "01a23b9a-5cf9-7453-9975-e4fd45fab1d7",
    "deviceId": "BUS001",
    "topic": "devices/BUS001/telemetry",
    "messageType": "telemetry",
    "processingStatus": "processed",
    "latitude": 17.385,
    "longitude": 78.486,
    "speed": 35.5,
    "receivedAt": "2026-12-03T11:11:41.913Z",
    "deviceTimestamp": "2026-12-03T10:30:00.000Z",
    "telemetry": [{ "latitude": 17.385, "longitude": 78.486, "speed": 35.5, "...": "..." }],
    "payload": { "deviceId": "BUS001", "latitude": 17.385, "...": "..." }
  }
}
```

Viewers receive events only for authorized devices; admins receive everything. Other server events
are `connected`, `subscribed`, `pong` and `error`. Clients that stop answering pings are disconnected.
For a client that cannot keep up, events are dropped (counted in `websocket_events_dropped_total`)
instead of buffering without limit. A frontend can always catch up through the REST API.

## 10. Reliability model

MQTT QoS by itself does **not** guarantee that a message reaches the database. The QoS level only
covers delivery between the broker and this service. This service adds the following guarantees:

* **Acknowledgement after durable acceptance.** For QoS 1 and 2, the broker is acknowledged
  (PUBACK/PUBREC) only after the message has been written to the local spool
  (`MQTT_ACK_MODE=spool`, the default) or committed to PostgreSQL (`MQTT_ACK_MODE=database`).
  QoS 2 messages are taken in before PUBREC, which closes the in-memory window mqtt.js otherwise has
  between PUBREC and PUBREL.
* **Durable spool.** Every received message is appended to `SPOOL_DIR` before it is acknowledged,
  and removed only after PostgreSQL has committed it. After a crash or restart, leftover spool
  segments are replayed. Replay is idempotent because the id assigned on receipt is the primary key.
  The spool survives process crashes; enable `SPOOL_FSYNC=true` to also survive power loss.
* **PostgreSQL outages.** Transient errors (connection refused or lost, pool exhaustion, timeouts,
  deadlocks, server restart) are retried with exponential backoff and jitter, indefinitely. Nothing is
  discarded. The health endpoint reports the outage and the database error counters increase.
* **Backpressure.** The in-memory queue is bounded (`INGEST_QUEUE_MAX`). When it is full, the service
  stops acknowledging and stops reading from the broker socket. With `MQTT_CLEAN=false` and QoS ≥1,
  the broker then holds the excess messages. Memory use never grows without limit.
* **Transactions.** Each batch inserts the messages, their telemetry and the device `last_seen_at`
  update in one transaction. If a batch fails with a non-transient error, its messages are retried one
  by one. If only the telemetry insert fails, the original message is still stored with status
  `failed`. If even that is impossible, the message is written to `SPOOL_DIR/dead-letter/YYYY-MM-DD.jsonl`
  (with its full payload) and counted in `mqtt_messages_failed_total`. Messages are never silently
  dropped.
* **Duplicates.** If a payload carries a message id (`MESSAGE_ID_FIELDS`), a unique `dedup_key`
  (SHA-256 of device-or-topic + message id) ensures redeliveries are stored once. Without such an id
  there is no reliable way to tell a redelivery from a new identical reading, so both are stored.
* **Graceful shutdown** (SIGINT, SIGTERM, SIGBREAK, or PM2's shutdown message): the service stops
  intake, sends DISCONNECT to the broker (the persistent session keeps queueing), drains the queue
  into PostgreSQL for up to `SHUTDOWN_TIMEOUT_MS`, leaves anything unfinished in the spool for the next
  start, then closes WebSockets, HTTP and the database pool.

Recommended broker settings: a persistent session (`MQTT_CLEAN=false`, with a stable `MQTT_CLIENT_ID`),
QoS 1 for telemetry, and broker-side persistence and queue limits configured (for example
`persistence true` and `max_queued_messages` in Mosquitto).

**Scaling further.** The pipeline depends only on the `IngestQueue` interface
(`src/ingest/bounded-queue.ts`). For much higher throughput, or multiple instances, replace it with a
Redis/BullMQ-backed queue, or use MQTT 5 shared subscriptions (`$share/group/topic`) with one
`MQTT_CLIENT_ID` per instance.

## 11. Security

* Credentials come only from environment variables and are never returned by the API. Logs redact
  passwords, tokens, the database URL, Authorization headers and `?token=`. Payload contents are logged
  only when `LOG_PAYLOADS=true`.
* JWT (HS256) authentication with roles; WebSocket connections are authenticated before the upgrade.
* CORS is an explicit allowlist (`*` is rejected in production). Requests are rate limited.
  `@fastify/helmet` sets security headers, and the request body limit is 64 KB.
* Every request is validated with Zod. Device ids and topic filters are validated, and runtime
  subscriptions require the admin role (optionally limited to allowed prefixes).
* In production the service refuses unencrypted MQTT to non-local brokers unless
  `MQTT_ALLOW_INSECURE=true`. TLS certificate verification is on by default.
* Use the least-privilege `mqtt_app` database role ([section 3](#3-postgresql-on-windows)).
* Internal errors return a generic 500 with a request id. Details go only to the logs.

## 12. Monitoring

Structured JSON logs (Pino) record startup, MQTT connect/disconnect/reconnect/auth failures,
subscriptions, incoming messages (debug), validation issues (warn), batch persistence (debug),
database errors, retries, dead-letters, WebSocket connections, API errors and shutdown.

Prometheus metrics at `GET /api/metrics` (token with the `metrics` role):

| Metric | Meaning |
|---|---|
| `mqtt_messages_received_total{qos}` | Received from the broker |
| `mqtt_messages_persisted_total{status}` | Committed to PostgreSQL |
| `mqtt_messages_failed_total` | Dead-lettered |
| `mqtt_messages_duplicate_total` | Skipped duplicates |
| `mqtt_message_validation_failures_total{kind}` | Invalid payloads or telemetry warnings |
| `mqtt_reconnects_total`, `mqtt_connected` | Broker connectivity |
| `db_errors_total{kind}` | Transient or permanent database errors |
| `mqtt_message_processing_latency_seconds` | Time from receipt to commit |
| `ingest_queue_depth`, `ingest_backpressure_total`, `spool_errors_total` | Pipeline health |
| `websocket_clients`, `websocket_events_sent_total`, `websocket_events_dropped_total` | Real-time stream |

Suggested alerts: `mqtt_connected == 0` for 5 minutes; `rate(db_errors_total[5m]) > 0`;
`increase(mqtt_messages_failed_total[1h]) > 0`; `ingest_queue_depth` close to `INGEST_QUEUE_MAX`;
and the number of files in `SPOOL_DIR` growing.

## 13. Tests

```powershell
npm test
```

The 64 tests run against **real components**: an in-process MQTT broker (aedes) speaking the real
protocol, and a throw-away **real PostgreSQL** instance (`embedded-postgres`) created in a temp
directory with the migrations applied. The database from your `.env` is never touched. To use your
own disposable database instead, set `TEST_DATABASE_URL` (its name must contain `test`; all of its
tables are truncated).

| File | Covers |
|---|---|
| `tests/mqtt.test.ts` | Successful connection, unreachable broker, auth failure and recovery, automatic reconnection with exactly-once resubscription, duplicate-connection guard |
| `tests/message.test.ts` | Valid JSON, non-JSON text, binary, malformed JSON, nested JSON with arrays, multiple devices, PostgreSQL insertion, invalid telemetry, duplicates, last-seen updates, QoS 0/2, retained messages, manual device approval |
| `tests/telemetry.test.ts` | Parser, normalizer and processor unit tests |
| `tests/reliability.test.ts` | Database temporarily unavailable (TCP cut), crash and spool replay, idempotent replay, `database` ack mode, telemetry-failure fallback and dead-letter (real constraint violations), backpressure |
| `tests/api.test.ts` | Health, auth and roles, pagination and filters, validation errors, devices, statistics, runtime subscriptions, CORS, OpenAPI, rate limiting |
| `tests/websocket.test.ts` | Authentication, event delivery after persistence, device/topic filtering, authorization filtering, message validation |
| `tests/shutdown.test.ts` | Graceful shutdown drains every accepted message and releases the spool |

`npm test` starts Vitest through `scripts/vitest.mjs`. The wrapper works around a Vitest bug on
Windows when the terminal's drive letter is lower-case (`d:\` instead of `D:\`).

## 14. Production deployment

**Directly on Windows or Linux with PM2:**

```powershell
npm ci
npm run build
npx prisma migrate deploy           # with an admin DATABASE_URL
npm install -g pm2
pm2 start ecosystem.config.cjs
pm2 save
pm2 logs mqtt-postgres-server
```

`ecosystem.config.cjs` runs a single fork-mode instance with `kill_timeout` set longer than
`SHUTDOWN_TIMEOUT_MS`. On Windows, `pm2-installer` or NSSM can register the process as a service.
Do **not** run several instances with the same `MQTT_CLIENT_ID`.

**Docker (optional).** By default the container connects to the PostgreSQL already installed on the
host. Set `DATABASE_URL=postgresql://mqtt_app:pw@host.docker.internal:5432/mqtt_database` in `.env`:

```bash
docker compose up -d --build
# optional PostgreSQL container instead of the host database:
docker compose --profile with-postgres up -d --build
```

The spool lives in the `app-data` volume. It must persist across container restarts.

**Checklist:** TLS to the broker (`mqtts://`); `NODE_ENV=production`; a strong `API_AUTH_SECRET`;
exact `CORS_ORIGINS`; a least-privilege database role; `SPOOL_DIR` on persistent disk with monitoring;
TLS termination (reverse proxy) for the HTTP API and `wss://`, with `TRUST_PROXY=true` behind it;
regular database backups; and a retention or partitioning plan for `mqtt_messages`
(see [Known limitations](#16-known-limitations)).

## 15. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `Invalid environment configuration: - DATABASE_URL ...` | Fix the variables listed (see `.env.example`) |
| `ECONNREFUSED 127.0.0.1:5432` | PostgreSQL is not running: check `Get-Service postgresql*` and `Start-Service postgresql-x64-17`. Messages are spooled meanwhile |
| `password authentication failed for user` | Wrong credentials in `DATABASE_URL`; URL-encode special characters (`@` → `%40`) |
| `database "mqtt_database" does not exist` | Create it ([section 3](#3-postgresql-on-windows)) |
| `permission denied for table ...` | Grant privileges to the app role, or run migrations with the admin role |
| `database encoding is "WIN1252" but must be UTF8` | Recreate the database with `ENCODING 'UTF8' TEMPLATE template0` |
| `session time zone is "..." but must be UTC` | A connection pooler drops the startup option; run `ALTER ROLE mqtt_app SET timezone = 'UTC'` |
| `MQTT authentication/authorization failed` | Check `MQTT_USERNAME`, `MQTT_PASSWORD`, `MQTT_CLIENT_ID` and the broker ACLs. The service keeps retrying at `MQTT_RECONNECT_MAX_PERIOD` |
| `MQTT broker unavailable` / repeated reconnects | Broker host or port, firewall, or the protocol (`mqtts` usually uses 8883, `wss` 443/8084) |
| TLS errors (`self-signed certificate`, `unable to verify`) | Set `MQTT_CA_FILE` to the broker's CA. Avoid `MQTT_REJECT_UNAUTHORIZED=false` |
| Connected but nothing is stored | Topics don't match (check `GET /api/mqtt/subscriptions`), a `failed` subscription (broker ACL), or messages land in `unauthorized_device` (approve the device or use `auto`) |
| Constant disconnects every few seconds | Another client uses the same `MQTT_CLIENT_ID` |
| `Broker granted a lower QoS than requested` | Broker limit; delivery guarantees are reduced to the granted QoS |
| 401 from the API | Missing or expired token, or a token signed with a different `API_AUTH_SECRET` |
| Browser CORS error | Add the exact origin (scheme + host + port) to `CORS_ORIGINS` |
| Files accumulating in `SPOOL_DIR` | PostgreSQL unreachable or slow; check `db_errors_total` and the logs |
| Files in `SPOOL_DIR/dead-letter` | Messages PostgreSQL rejected permanently; inspect the `error` field, fix the cause, and re-publish if needed |
| Tests fail with `Cannot read properties of undefined (reading 'config')` | Run them through `npm test` (see section 13) |

## 16. Known limitations

* **Retention.** `mqtt_messages` grows without limit. At high volume, add time-based partitioning
  (for example monthly, or TimescaleDB) and a retention job; neither is included.
* **Counting cost.** Paginated endpoints run `count(*)` and statistics scan aggregates (statistics are
  cached for 5 seconds). On tables with tens of millions of rows, switch to keyset pagination or
  estimated counts.
* **Deduplication** is only possible when devices send a message id. Without one, a QoS 1 redelivery
  after a broker or connection failure is stored twice.
* **Single instance per client id.** Horizontal scaling needs MQTT 5 shared subscriptions or an
  external queue (see section 10).
* **Spool durability** without `SPOOL_FSYNC=true` covers process crashes but not OS crashes or power
  loss in the last few milliseconds before a write reaches disk.
* **Devices are marked offline** by a once-per-minute sweep after `DEVICE_OFFLINE_AFTER_SECONDS` of
  silence, not instantly. Use an MQTT Last Will on a status topic for immediate offline events.
* **JWT** tokens are stateless: revoking one token means rotating `API_AUTH_SECRET`, which invalidates
  all of them. Add an identity provider if per-user revocation is needed.
* `npm audit` reports advisories in `effect`, a transitive dependency of the Prisma **CLI** config
  loader. It is a dev/migration-time tool that never processes untrusted input at runtime.
