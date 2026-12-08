# BMS Backend — Technical Documentation

**System:** `mqtt-postgres-server`, the MQTT → PostgreSQL ingestion and cafeteria-analytics backend of the BMS (Building Management System) project
**Version documented:** 1.0.0 (package.json), database migrations up to `20261207120000_cafeterias_users`
**Document date:** 2026-12-08
**Audience:** backend and frontend developers, DevOps / operations engineers, QA, and project stakeholders

| Part | Contents | Main readers |
|---|---|---|
| [Part I — Software Requirements Specification (SRS)](#part-i--software-requirements-specification-srs) | What the system must do and how well | Stakeholders, QA, all developers |
| [Part II — Architecture](#part-ii--architecture) | How the code is built and why | Backend developers |
| [Part III — API Reference](#part-iii--api-reference) | REST and WebSocket contract | Frontend developers, integrators |
| [Part IV — Configuration, Operations and Testing](#part-iv--configuration-operations-and-testing) | Running, deploying, monitoring, testing | DevOps, QA |
| [Appendices](#appendices) | Glossary, error codes, traceability, known issues | Everyone |

The project [README](../README.md) holds the step-by-step setup guide (PostgreSQL installation on Windows, first run, troubleshooting). This document is the reference specification; where the two overlap, they agree.

---

## Contents

- [Part I — Software Requirements Specification (SRS)](#part-i--software-requirements-specification-srs)
  - [1. Introduction](#1-introduction)
  - [2. Overall description](#2-overall-description)
  - [3. Functional requirements](#3-functional-requirements)
  - [4. Non-functional requirements](#4-non-functional-requirements)
  - [5. External interface requirements](#5-external-interface-requirements)
  - [6. Data requirements](#6-data-requirements)
- [Part II — Architecture](#part-ii--architecture)
  - [7. System context](#7-system-context)
  - [8. Layered structure and source tree](#8-layered-structure-and-source-tree)
  - [9. Component reference](#9-component-reference)
  - [10. Message lifecycle (end to end)](#10-message-lifecycle-end-to-end)
  - [11. Message processing rules](#11-message-processing-rules)
  - [12. Cafeteria analytics design](#12-cafeteria-analytics-design)
  - [13. Database design](#13-database-design)
  - [14. Startup and shutdown](#14-startup-and-shutdown)
  - [15. Reliability design](#15-reliability-design)
  - [16. Security architecture](#16-security-architecture)
  - [17. Key design decisions](#17-key-design-decisions)
  - [18. Extension points](#18-extension-points)
- [Part III — API Reference](#part-iii--api-reference)
  - [19. Conventions](#19-conventions)
  - [20. Endpoint summary](#20-endpoint-summary)
  - [21. Authentication endpoints](#21-authentication-endpoints)
  - [22. Cafeteria endpoints](#22-cafeteria-endpoints)
  - [23. Message endpoints](#23-message-endpoints)
  - [24. Device endpoints](#24-device-endpoints)
  - [25. Subscription endpoints](#25-subscription-endpoints)
  - [26. Statistics, metrics and health](#26-statistics-metrics-and-health)
  - [27. WebSocket API](#27-websocket-api)
- [Part IV — Configuration, Operations and Testing](#part-iv--configuration-operations-and-testing)
  - [28. Configuration reference](#28-configuration-reference)
  - [29. Build, run and CLI scripts](#29-build-run-and-cli-scripts)
  - [30. Deployment](#30-deployment)
  - [31. Monitoring and alerting](#31-monitoring-and-alerting)
  - [32. Testing](#32-testing)
- [Appendices](#appendices)
  - [A. Glossary](#a-glossary)
  - [B. Error code catalogue](#b-error-code-catalogue)
  - [C. Processing status reference](#c-processing-status-reference)
  - [D. Requirements traceability](#d-requirements-traceability)
  - [E. Known limitations and recommendations](#e-known-limitations-and-recommendations)
  - [F. Developer onboarding checklist](#f-developer-onboarding-checklist)

---

# Part I — Software Requirements Specification (SRS)

## 1. Introduction

### 1.1 Purpose

This SRS defines the functional and non-functional requirements of the BMS backend. It is the baseline against which the implementation, the automated tests and later changes are checked.

### 1.2 Scope

The backend:

1. Connects to an MQTT broker (in production, AWS IoT Core over mutual TLS) and subscribes to configured topics.
2. Stores **every** received message in PostgreSQL without loss, including malformed and binary payloads.
3. Normalizes generic telemetry (temperature, humidity, GPS, speed, battery) into a common table.
4. Extracts **cafeteria BMS data** (food-counter queue length and status, total occupancy, entrance in/out counters) into structured tables.
5. Serves the data through an authenticated REST API and a real-time WebSocket stream. Its main consumer is the cafeteria dashboard (`../cafeteria-frontend`).
6. Manages dashboard user accounts, devices and runtime topic subscriptions.

Out of scope: publishing commands to devices, the frontend user interface, broker administration, and long-term data retention or archiving (see [Appendix E](#e-known-limitations-and-recommendations)).

### 1.3 Definitions

See [Appendix A — Glossary](#a-glossary). Requirement keywords: **shall** = mandatory, **should** = recommended.

### 1.4 References

| Reference | Location |
|---|---|
| Setup guide and troubleshooting | [README.md](../README.md) |
| Full list of configuration settings | [.env.example](../.env.example) |
| Database schema | [prisma/schema.prisma](../prisma/schema.prisma) and [prisma/migrations/](../prisma/migrations/) |
| Live OpenAPI / Swagger UI | `GET /docs` on a running server (outside production by default) |
| MQTT 3.1.1 / 5.0 | OASIS MQTT specifications |

## 2. Overall description

### 2.1 Product perspective

The backend sits between the IoT sensors and the dashboards. It runs independently of both: the broker can be down while the API keeps serving stored data, and PostgreSQL can be down while messages keep being received and buffered on local disk.

```mermaid
flowchart LR
  S[Cafeteria sensors<br/>and other IoT devices] -->|MQTT publish| B[(MQTT broker<br/>AWS IoT Core)]
  B -->|subscribe, mTLS| BE[BMS backend<br/>mqtt-postgres-server]
  BE <-->|SQL| DB[(PostgreSQL)]
  BE -->|REST /api| FE[Cafeteria dashboard<br/>cafeteria-frontend]
  BE -->|WebSocket /ws| FE
  BE -->|/api/metrics| P[Prometheus]
  OPS[Operator / admin] -->|CLI scripts, admin API| BE
```

### 2.2 Product functions (summary)

| # | Function |
|---|---|
| F1 | MQTT connection management with automatic reconnection and resubscription |
| F2 | Lossless message intake: durable spool, bounded queue, batched transactional writes |
| F3 | Payload parsing, device identification, telemetry normalization, deduplication |
| F4 | Cafeteria BMS extraction (counters, occupancy, entrances) |
| F5 | Device registry with auto / manual / strict authorization |
| F6 | Cafeteria management and live / historical analytics |
| F7 | User accounts with email/password login issuing JWTs |
| F8 | REST query API for messages, devices, telemetry and statistics |
| F9 | Real-time WebSocket stream of committed messages |
| F10 | Health checks, Prometheus metrics and structured logging |

### 2.3 User classes

| Class | Role | Typical actions |
|---|---|---|
| Dashboard viewer | `viewer` | Signs in, views cafeterias, live occupancy, queue and history charts |
| Administrator | `admin` | Everything a viewer can do; creates and edits cafeterias; approves or blocks devices; adds or removes topics |
| Monitoring system | `metrics` | Scrapes `/api/metrics` only |
| API client / service | `viewer` or `admin` | Uses a token from `npm run token`, not tied to a user account |
| Operator | (shell access) | Configures `.env`, runs migrations and CLI scripts, deploys, reads logs |
| Load balancer / orchestrator | public | Calls `/api/health` and `/api/health/ready` |

### 2.4 Operating environment

| Item | Requirement |
|---|---|
| Runtime | Node.js ≥ 22.12, ESM TypeScript compiled to `dist/` |
| Database | PostgreSQL ≥ 14, **UTF8** encoding, session time zone **UTC** (both checked at startup) |
| Broker | Any MQTT 3.1 / 3.1.1 / 5 broker over `mqtt://`, `mqtts://`, `ws://` or `wss://`. Production: AWS IoT Core with X.509 client certificate |
| OS | Windows (current deployment, PM2) or Linux; Docker image available |
| Disk | Persistent, writable directory for the spool (`SPOOL_DIR`) |

### 2.5 Design and implementation constraints

- Exactly **one running instance per `MQTT_CLIENT_ID`**. The broker disconnects duplicate client ids.
- Prisma 7 with the `@prisma/adapter-pg` driver adapter, which requires the session time zone to be UTC.
- The sensor payload format is fixed by the device firmware and cannot be changed by the backend (see [§12.1](#121-sensor-payload-format)).
- Credentials are supplied only through environment variables and certificate files.

### 2.6 Assumptions and dependencies

- The broker's ACLs control which clients may publish to which topics. Because of this, the topic is trusted over the payload when the two disagree about a device id.
- The cafeteria sensor reports entrance counters **cumulatively** and occasionally sends two messages with the same timestamp and slightly different values ([§12.3](#123-entrance-flow-algorithm)).
- Sensor clocks may be wrong. Readings more than `MAX_CLOCK_SKEW_SECONDS` in the future are rejected.

## 3. Functional requirements

Each requirement has an ID that is used in the [traceability matrix](#d-requirements-traceability).

### 3.1 MQTT connectivity

| ID | Requirement |
|---|---|
| FR-MQ-01 | The system shall connect to the broker configured by `MQTT_BROKER_URL`, with optional username/password, CA certificate and client certificate/key (mutual TLS). |
| FR-MQ-02 | The system shall reconnect automatically after a connection loss, with exponential backoff between `MQTT_RECONNECT_PERIOD` and `MQTT_RECONNECT_MAX_PERIOD`. |
| FR-MQ-03 | After every (re)connection the system shall apply each configured subscription exactly once and record its state (`pending`, `active`, `failed`) and granted QoS. |
| FR-MQ-04 | The system shall support static topics (`MQTT_TOPICS`, with optional per-topic QoS) and runtime topics added by an administrator, which are stored in the database and restored after restarts. |
| FR-MQ-05 | The system shall refuse runtime subscriptions to `$`-prefixed system topics and, when `MQTT_SUBSCRIPTION_ALLOWED_PREFIXES` is set, to topics outside those prefixes. |
| FR-MQ-06 | The system shall use a persistent session by default (`MQTT_CLEAN=false`) so the broker queues QoS ≥ 1 messages while the service is offline. |
| FR-MQ-07 | The system shall detect broker authentication/authorization failures, log them distinctly and keep retrying. |

### 3.2 Message intake and persistence

| ID | Requirement |
|---|---|
| FR-IN-01 | Every received message shall be assigned a time-ordered UUIDv7 at reception and stored in `mqtt_messages` with topic, QoS, retain flag, reception time, size and the original payload (UTF-8 text, or base64 for binary data). |
| FR-IN-02 | For QoS 1 and 2, the broker shall be acknowledged only after the message is durably accepted: written to the spool (`MQTT_ACK_MODE=spool`) or committed to PostgreSQL (`MQTT_ACK_MODE=database`). |
| FR-IN-03 | Messages shall be appended to a local spool before acknowledgement and removed from it only after PostgreSQL commits them. Leftover spool entries shall be replayed at startup, and replay shall be idempotent. |
| FR-IN-04 | Transient database errors shall be retried with exponential backoff and jitter, indefinitely, without discarding messages. |
| FR-IN-05 | Messages, their telemetry, BMS rows and the device `last_seen_at` update shall be written in one transaction per batch. |
| FR-IN-06 | If a batch fails with a non-transient error, its messages shall be retried one by one. If the normalized data cannot be stored, the original message shall still be stored with status `failed`. If even that fails, the message shall be written to a dead-letter file. No message shall be silently dropped. |
| FR-IN-07 | When the payload carries a message id (`MESSAGE_ID_FIELDS`), redeliveries of the same message shall be stored only once. |
| FR-IN-08 | When the in-memory queue is full, the system shall stop acknowledging and stop reading from the broker socket (backpressure) instead of growing memory. |

### 3.3 Message processing

| ID | Requirement |
|---|---|
| FR-PR-01 | The system shall accept JSON (object, array, scalar), plain text, binary and empty payloads without failing. Malformed JSON shall be stored raw with status `invalid_payload`. |
| FR-PR-02 | The device id shall be resolved, first match wins, from: `DEVICE_ID_TOPIC_MAP` (exact topic), `DEVICE_ID_TOPIC_PATTERNS` (`{deviceId}` placeholder), the first `+` level of the matching subscription, then the payload fields in `DEVICE_ID_PAYLOAD_FIELDS`. Ids shall match `DEVICE_ID_REGEX`. |
| FR-PR-03 | When the topic and payload disagree on the device id, the topic value shall be used and a warning recorded. |
| FR-PR-04 | The system shall normalize recognised telemetry fields and aliases (including nested containers and arrays of readings) into `device_telemetry`, and reject out-of-range values with a warning. |
| FR-PR-05 | Each message shall receive a processing status (see [Appendix C](#c-processing-status-reference)) and, where applicable, a human-readable `processing_error`. |
| FR-PR-06 | Payloads above `MAX_PAYLOAD_BYTES` shall be stored raw without parsing. At most `MAX_READINGS_PER_MESSAGE` readings shall be normalized per message. |

### 3.4 Cafeteria BMS data

| ID | Requirement |
|---|---|
| FR-BMS-01 | For JSON messages from an identified, authorized device, the system shall extract counter rows from every `<Name>Q` / `<Name>T` key pair into `counter_status`. |
| FR-BMS-02 | The system shall extract `Total_Occupancy` into `cafeteria_occupancy` and `<Entrance>_in` / `<Entrance>_out` into `entrance_counts`. |
| FR-BMS-03 | New counters and entrances shall be picked up automatically, without code changes. |
| FR-BMS-04 | Each BMS row shall be timestamped with the device timestamp when present, otherwise the reception time. |

### 3.5 Device management

| ID | Requirement |
|---|---|
| FR-DV-01 | The system shall keep a device registry (`devices`) with name, type, metadata, `last_seen_at`, connection status and authorization flag. |
| FR-DV-02 | Unknown devices shall be handled according to `DEVICE_REGISTRATION_MODE`: `auto` (register and authorize), `manual` (register, not authorized), `strict` (do not register). |
| FR-DV-03 | Messages from unauthorized or unknown devices shall still be stored, but without telemetry or BMS rows. |
| FR-DV-04 | A device blocked by an administrator shall stay blocked in every mode. |
| FR-DV-05 | Devices silent for longer than `DEVICE_OFFLINE_AFTER_SECONDS` shall be marked `offline` by a once-per-minute sweep. |
| FR-DV-06 | Administrators shall be able to register, rename, authorize and block devices through the API. Viewers shall see only authorized devices. |

### 3.6 Cafeterias and analytics

| ID | Requirement |
|---|---|
| FR-CF-01 | Administrators shall be able to create, update and delete cafeterias (name, location, seat count, mapped sensor device, dashboard layout configuration). Names shall be unique (case-insensitive). Deleting a cafeteria shall keep the sensor data. |
| FR-CF-02 | Viewers shall be able to list cafeterias with their latest occupancy. |
| FR-CF-03 | The live view shall return current occupancy, each configured counter's queue length, status and load percentage, entrance totals, and a `stale` flag when no data arrived within `DEVICE_OFFLINE_AFTER_SECONDS`. |
| FR-CF-04 | Counter queue readings below 0 or above `MAX_VALID_QUEUE` shall be treated as sensor glitches: excluded from history and reported as `null` in the live view. |
| FR-CF-05 | The system shall return time-bucketed history (buckets of 1m, 5m, 15m, 30m, 1h or 1d) for occupancy (avg/min/max/count), counter queues (avg/min/max/count) and entrance flows (people in/out). Hour and day buckets shall be aligned to `STATS_TIMEZONE`. |
| FR-CF-06 | Entrance flows shall be derived from the cumulative counters using the increase of the running maximum, with a drop below 50 % of the previous value treated as a counter reset. |
| FR-CF-07 | A history request shall cover at most 92 days and 10,000 buckets, and `start` shall be before `end`. |

### 3.7 Authentication and user accounts

| ID | Requirement |
|---|---|
| FR-AU-01 | Users shall sign in with email and password and receive a JWT valid for `AUTH_TOKEN_TTL`. |
| FR-AU-02 | When `AUTH_REGISTRATION_ENABLED=true`, anyone shall be able to create a `viewer` account. Admin accounts shall be created only through the `user:create` CLI script. |
| FR-AU-03 | Passwords shall be stored as salted scrypt hashes and compared in constant time. Login shall take a similar time whether or not the email exists. |
| FR-AU-04 | Every endpoint except health, login and register shall require a valid bearer token with a sufficient role. |
| FR-AU-05 | Operators shall be able to issue service tokens for any role with `npm run token`. |

### 3.8 Query API, real-time stream and observability

| ID | Requirement |
|---|---|
| FR-AP-01 | The API shall list stored messages with pagination and filters (device, exact topic or `prefix/#`, date range, processing status) and return one message with its telemetry. |
| FR-AP-02 | The API shall return per-device messages, telemetry, the latest message and the last known value of each metric. |
| FR-AP-03 | The API shall return aggregate statistics (message counts by status, today's count in `STATS_TIMEZONE`, device counts, MQTT state, runtime counters). |
| FR-WS-01 | Authenticated clients shall be able to open a WebSocket, subscribe by device id and/or topic filter, and receive an event for each matching message **after** PostgreSQL has committed it. |
| FR-WS-02 | Viewer clients shall receive events only for authorized devices. |
| FR-OB-01 | The system shall expose a public liveness endpoint (always 200) and a readiness endpoint (200 only when MQTT and PostgreSQL are both connected). |
| FR-OB-02 | The system shall expose Prometheus metrics and write structured JSON logs. |

## 4. Non-functional requirements

| ID | Category | Requirement | How it is met |
|---|---|---|---|
| NFR-01 | Reliability | No accepted message shall be lost through a process crash, restart or PostgreSQL outage. | Spool before ack, idempotent replay, unlimited transient retries, dead-letter file ([§15](#15-reliability-design)) |
| NFR-02 | Reliability | With `SPOOL_FSYNC=true`, messages shall also survive power loss. | `fsync` per spooled message |
| NFR-03 | Availability | The HTTP API shall stay available while the broker or the database is down. | Independent lifecycles; health reports `degraded` |
| NFR-04 | Performance | Ingestion shall batch writes. Default throughput settings: 4 workers × batches of up to 100 messages. | `INGEST_CONCURRENCY`, `INGEST_BATCH_SIZE`, `INGEST_BATCH_WAIT_MS` |
| NFR-05 | Resource bounds | Memory use shall be bounded under any load. | Bounded queue (`INGEST_QUEUE_MAX`), WebSocket send buffer limit, 64 KB HTTP body limit, payload size limit |
| NFR-06 | Security | Transport security, least privilege, input validation and no credential leakage. | [§16](#16-security-architecture) |
| NFR-07 | Security | In production, unencrypted MQTT to a non-local broker shall be refused unless explicitly allowed, and the CORS wildcard shall be rejected. | Startup validation in `config/` |
| NFR-08 | Correctness | All timestamps shall be stored as UTC `timestamptz` with millisecond precision. | Session `TimeZone=UTC`, startup check |
| NFR-09 | Configurability | All behaviour shall be configurable through environment variables, validated at startup with a readable error list. | `src/config/env.ts` (Zod) |
| NFR-10 | Observability | Every significant event shall be logged in structured form. Secrets shall be redacted. | Pino logger with redaction ([§31](#31-monitoring-and-alerting)) |
| NFR-11 | Maintainability | Strict TypeScript, layered architecture, pure processing functions, automated tests against a real broker and a real PostgreSQL. | [§8](#8-layered-structure-and-source-tree), [§32](#32-testing) |
| NFR-12 | Portability | The service shall run on Windows and Linux, directly or in Docker. | PM2 config, Dockerfile, `SIGBREAK` handling |
| NFR-13 | Graceful shutdown | On stop, the service shall drain accepted messages within `SHUTDOWN_TIMEOUT_MS` and leave anything unfinished in the spool. | [§14.2](#142-shutdown-sequence) |
| NFR-14 | API latency | Statistics shall be cached for 5 seconds so polling dashboards do not load the database. | `StatisticsService` |

## 5. External interface requirements

| Interface | Protocol | Details |
|---|---|---|
| MQTT broker | MQTT 3.1 / 3.1.1 / 5 over TCP, TLS or WebSocket | Subscriber only. QoS 0, 1, 2. Persistent session. [§9.2](#92-mqtt-layer-srcmqtt) |
| PostgreSQL | PostgreSQL wire protocol via `pg` pool | Pool size `DB_POOL_MAX`, statement timeout `DB_STATEMENT_TIMEOUT_MS`. [§13](#13-database-design) |
| REST API | HTTP/1.1 JSON, port `PORT` (default 3000) | [Part III](#part-iii--api-reference) |
| WebSocket | `ws(s)://host/ws?token=<JWT>` | [§27](#27-websocket-api) |
| Metrics | Prometheus text format, `GET /api/metrics` | [§31](#31-monitoring-and-alerting) |
| File system | `SPOOL_DIR` (spool segments + `dead-letter/`), `certs/` | Must be persistent |
| CLI | `npm run token`, `user:create`, `seed:cafeteria` | [§29](#29-build-run-and-cli-scripts) |

## 6. Data requirements

- Every received message shall be kept in full (`raw_payload`), recoverable byte-for-byte.
- The parsed JSON payload shall be stored as JSONB for querying.
- The structured BMS tables shall reference their source message (`message_id`, cascade on delete), so deleting a message removes its derived rows.
- Retention: none is implemented. All data is kept indefinitely (see [Appendix E](#e-known-limitations-and-recommendations)).
- Personal data: only user accounts (`users`: email, name, password hash). Sensor data contains no personal information (people are counted, not identified).

---

# Part II — Architecture

## 7. System context

The backend is a single Node.js process with two independent halves that share the database and an in-process event bus:

- **Ingestion half:** MQTT → spool → queue → workers → PostgreSQL
- **Serving half:** Fastify HTTP API + WebSocket hub

```mermaid
flowchart TB
  subgraph Process["Node.js process (src/server.ts → src/application.ts)"]
    direction TB
    subgraph Ingest["Ingestion pipeline"]
      MC[MqttConnectionManager] --> MH[MqttMessageHandler]
      MH -->|1. append| SP[(DurableSpool<br/>SPOOL_DIR/*.jsonl)]
      MH -->|2. enqueue| Q[BoundedQueue]
      Q --> W[IngestionService<br/>N workers]
      W --> PR[MessageProcessor<br/>parser · normalizer · BMS extractor]
      W -->|3. transaction| REPO[Repositories]
      W -.->|dead letter| DL[(dead-letter/*.jsonl)]
      W -->|4. release| SP
    end
    subgraph Serve["Serving"]
      HTTP[Fastify app<br/>routes + middleware] --> SVC[Services]
      SVC --> REPO
      WS[WebSocketHub]
    end
    W -- "'persisted' event<br/>(after commit)" --> WS
    SUB[TopicSubscriptionService] --> MC
    HTTP --> SUB
  end
  BROKER[(MQTT broker)] --> MC
  REPO --> PG[(PostgreSQL)]
  CLIENT[Dashboard / API clients] --> HTTP
  CLIENT <--> WS
```

## 8. Layered structure and source tree

```
mqtt-postgres-server/
├── src/
│   ├── server.ts                 Entry point: load env, create logger, start app, install signal handlers
│   ├── application.ts            Composition root: builds and wires every component; start()/stop()
│   ├── app.ts                    Fastify app: plugins (helmet, CORS, rate limit, JWT, WebSocket, Swagger) + routes
│   ├── config/
│   │   ├── env.ts                Zod schema for every environment variable (fail fast)
│   │   ├── mqtt.config.ts        Builds mqtt.js options (TLS files, session, reconnect), parses MQTT_TOPICS
│   │   └── database.ts           pg Pool + Prisma client; ping; server settings check
│   ├── mqtt/
│   │   ├── mqtt.connection.ts    Connection lifecycle, backoff, status, auth-failure detection
│   │   ├── mqtt.client.ts        mqtt.js client factory (swappable in tests)
│   │   ├── mqtt.message-handler.ts  Inbound entry point: envelope, spool, enqueue, controlled ack
│   │   ├── mqtt.subscriber.ts    Subscribe/unsubscribe helpers with per-topic results
│   │   └── mqtt.types.ts         Shared types (MessageEnvelope, status, subscription)
│   ├── ingest/
│   │   ├── spool.ts              Durable write-ahead log + dead-letter files
│   │   └── bounded-queue.ts      Bounded async queue (IngestQueue interface)
│   ├── processors/               Pure functions, no I/O
│   │   ├── payload.parser.ts     Bytes → json | text | binary | empty, size limit, malformed JSON detection
│   │   ├── telemetry.normalizer.ts  Alias matching, nested containers, arrays, timestamps
│   │   ├── payload.validator.ts  Zod range checks for normalized readings
│   │   ├── message.processor.ts  Device id, message type, dedup key, status (prepare + finalize)
│   │   └── bms.extractor.ts      Cafeteria counter / occupancy / entrance extraction
│   ├── services/                 Business logic
│   │   ├── ingestion.service.ts  Worker pool, batching, retry, fallback, dead letter, events
│   │   ├── subscription.service.ts  Static + runtime topics, apply on (re)connect
│   │   ├── device.service.ts     Registry, authorization cache, offline sweeper
│   │   ├── cafeteria.service.ts  Cafeteria CRUD, live view, history shaping
│   │   ├── auth.service.ts       Users, scrypt hashing, login
│   │   ├── statistics.service.ts Cached aggregate statistics
│   │   ├── message.service.ts / telemetry.service.ts  Thin query services
│   ├── repositories/             Data access (Prisma + raw SQL)
│   │   ├── message.repository.ts, telemetry.repository.ts, device.repository.ts
│   │   ├── bms.repository.ts     Builds and inserts BMS rows
│   │   └── cafeteria.repository.ts  Cafeteria CRUD + live/history SQL (date_bin, window functions)
│   ├── routes/                   HTTP endpoints with Zod request schemas
│   │   ├── auth / cafeteria / mqtt / device / statistics / health .routes.ts
│   │   └── schemas.ts            Shared pagination, date range, device id schemas
│   ├── middleware/
│   │   ├── auth.middleware.ts    JWT registration, requireRole(), roles
│   │   └── error.middleware.ts   ApiError + uniform error responses
│   ├── websocket/websocket.server.ts  WebSocketHub: auth, subscriptions, broadcast, heartbeat
│   ├── metrics/metrics.ts        prom-client registry + in-process runtime counters
│   ├── utils/                    ids (UUIDv7, sha256), logger (Pino + redaction), retry, shutdown, topic matching
│   └── generated/prisma/         Generated Prisma client (do not edit; git-ignored)
├── prisma/                       schema.prisma + SQL migrations
├── scripts/                      create-token, create-user, seed-cafeteria, vitest wrapper
├── tests/                        Vitest suites + helpers (in-process broker, embedded PostgreSQL, TCP proxy)
├── certs/                        Broker CA + device certificate/key (git-ignored)
├── data/spool/                   Runtime spool (git-ignored)
├── Dockerfile, docker-compose.yml, ecosystem.config.cjs (PM2)
└── .env.example                  Documented configuration template
```

**Dependency rule.** Dependencies point downwards only:

```
routes / websocket  →  services  →  repositories  →  Prisma / pg
                         ↓
                    processors (pure, no I/O)
```

`application.ts` is the only place that constructs objects. Every class receives its collaborators through its constructor (manual dependency injection), so tests can replace the MQTT client factory, the database URL and the timing settings.

## 9. Component reference

### 9.1 Configuration (`src/config`)

| Component | Responsibility |
|---|---|
| `env.ts` | Parses `process.env` with Zod: types, ranges, defaults, cross-field rules (for example `MQTT_CERT_FILE` requires `MQTT_KEY_FILE`, no `*` CORS in production). Throws `EnvValidationError` listing **every** problem, and `server.ts` exits with code 1. |
| `mqtt.config.ts` | Turns env into mqtt.js options: reads the CA/cert/key files, applies protocol/port overrides, session expiry (MQTT 5), keepalive. Produces warnings (for example insecure transport) and refuses insecure production setups. `parseTopicList` parses `topic:qos` entries. |
| `database.ts` | Creates a bounded `pg.Pool` with `-c TimeZone=UTC`, wraps it in the Prisma adapter, and provides `ping()`, `serverSettings()` and `close()`. Idle-client errors are logged, never fatal. |

### 9.2 MQTT layer (`src/mqtt`)

| Component | Responsibility |
|---|---|
| `MqttConnectionManager` | Owns the single client. States: `idle → connecting → connected ↔ reconnecting/offline → closing → closed`. Exponential reconnect backoff, reconnect counter, `authFailed` flag, `connected`/`disconnected` events, graceful DISCONNECT on stop. |
| `MqttMessageHandler` | Implements the inbound sink. For each PUBLISH: build a `MessageEnvelope` (UUIDv7 id, receive time), increment metrics, append to the spool, enqueue, then call `done()`. The broker ack is sent only when `done()` runs. Handles QoS 2 before PUBREC, ignores DUP redeliveries of in-flight QoS 2 packet ids, and clears that state when a new session starts. |
| `MqttSubscriber` | Subscribes to a batch of topics and reports a per-topic result (ok, granted QoS, error). Detects broker refusals (granted QoS `0x80`) and downgrades. |

### 9.3 Ingestion (`src/ingest`, `IngestionService`)

| Component | Responsibility |
|---|---|
| `DurableSpool` | Append-only JSONL segment files (`segment-<epoch ms>-<pid>-<seq>.jsonl`). Each line stores id, topic, base64 payload, QoS, retain, dup and receive time. A segment is deleted when every entry in it has been completed. Rotates after `SPOOL_SEGMENT_MAX_ENTRIES` entries or on a timer. On `open()`, leftover segments are queued for replay. Writes dead-letter records to `dead-letter/YYYY-MM-DD.jsonl`. |
| `BoundedQueue` | Async FIFO with fixed capacity: `offer`, `waitForSpace`, `take(max, waitMs)` for batching, `close`. Implements the `IngestQueue` interface (the replacement point for Redis/BullMQ). |
| `IngestionService` | Starts `INGEST_CONCURRENCY` worker loops plus a spool replay task. Each worker takes up to `INGEST_BATCH_SIZE` items (waiting at most `INGEST_BATCH_WAIT_MS` to fill a batch), prepares them, resolves devices, finalizes them, and persists them in one transaction. Handles retry, fallback and dead-lettering. Emits `persisted` events after commit. |

### 9.4 Processing (`src/processors`, all pure)

| Component | Responsibility |
|---|---|
| `payload.parser` | Classifies payload bytes. Valid UTF-8 that parses as JSON → `json`. UTF-8 that looks like JSON but fails to parse → `text` + `malformedJson`. Other UTF-8 → `text`. Invalid UTF-8 → `binary` (base64). Zero bytes → `empty`. Applies `MAX_PAYLOAD_BYTES`. |
| `telemetry.normalizer` | Searches the payload (and nested containers such as `data`, `gps`, `location`, `sensors`, `battery`) for known keys and aliases, case- and separator-insensitively. Handles GeoJSON points, arrays of readings, scalar payloads on metric-named topics, and timestamps as ISO-8601 or epoch seconds/milliseconds. Extracts payload device id, message id, message type and device status. Unrecognised fields go to `additional_data`. |
| `payload.validator` | Zod ranges for each metric (for example latitude −90..90). Out-of-range values are dropped with an issue. |
| `message.processor` | `prepare(envelope)`: parse, normalize, resolve device id, message type (payload type or last topic level), dedup key, initial status. `finalize(prepared, deviceAccess)`: applies authorization, strips readings from unauthorized/unknown devices, and upgrades `processed` to `processed_with_warnings` when there are issues. |
| `bms.extractor` | Recognises cafeteria payloads by shape ([§12.1](#121-sensor-payload-format)). Returns `null` for anything else. |

### 9.5 Services and repositories

| Service | Repository | Notes |
|---|---|---|
| `DeviceService` | `DeviceRepository` | 30 s authorization cache (≤ 100 k entries), invalidated on register/update. Registers discovered devices with `createMany … skipDuplicates`. `touchLastSeen` never moves `last_seen_at` backwards (replays are safe). Devices are sorted by id before updating to avoid deadlocks between workers. |
| `CafeteriaService` | `CafeteriaRepository` | CRUD with case-insensitive name uniqueness. Live view and history ([§12](#12-cafeteria-analytics-design)). Raw SQL for `LATERAL` latest lookups and `date_bin` bucketing. |
| `AuthService` | Prisma `user` | scrypt (N = 16384, r = 8, p = 1, 64-byte key, 16-byte salt). Stored as `scrypt$N$r$p$salt$hash`, so the parameters can change later without breaking old hashes. |
| `TopicSubscriptionService` | Prisma `mqttSubscription` | Merges env and DB topics. A generation counter discards results of superseded apply runs. Removals made while disconnected are deferred until the next connection. |
| `StatisticsService` | `MessageRepository` | One aggregate SQL query plus a group-by, cached for 5 s. Runtime counters come from memory. |
| `MessageService`, `TelemetryService` | `MessageRepository`, `TelemetryRepository` | Paginated queries. `lastKnownValues` uses one `UNION ALL` of index-backed `LIMIT 1` lookups. |

### 9.6 HTTP and WebSocket

| Component | Responsibility |
|---|---|
| `app.ts` | Fastify with Zod type provider, `x-request-id` / UUIDv7 request ids, 64 KB body limit, Helmet, CORS allowlist, global rate limit, JWT, WebSocket plugin, Swagger UI (`/docs`). |
| `auth.middleware.ts` | HS256 JWT with issuer/audience checks. `requireRole(...roles)` is a preHandler; `admin` passes every role check. |
| `error.middleware.ts` | `ApiError(status, code, message, details?)` and one error-body shape for validation errors, API errors, Fastify client errors (400–499) and unexpected errors (generic 500). |
| `WebSocketHub` | Authenticates before upgrade (query token or Authorization header), enforces `WS_MAX_CLIENTS` and per-connection subscription limits, broadcasts `persisted` events filtered by device/topic and authorization, drops events for slow clients (`WS_MAX_BUFFERED_BYTES`), and terminates clients that miss a ping/pong heartbeat. |

### 9.7 Cross-cutting utilities (`src/utils`, `src/metrics`)

| Utility | Purpose |
|---|---|
| `ids.ts` | UUIDv7 generation (time-ordered primary keys), SHA-256 hex |
| `retry.ts` | `retry(fn, {baseMs, maxMs, isRetryable, signal, onRetry})` with full-jitter exponential backoff. `isTransientDbError` classifies connection, pool, timeout, deadlock, serialization and restart errors (PG SQLSTATE classes `08`, `53`, `57P` and codes `40001`, `40P01`, `55P03`, `58000`, `58030`; Prisma P1001/P1002/P1008/P1011/P1017/P2024/P2028/P2034). `AbortedError` for shutdown |
| `topic.ts` | MQTT filter validation, `+`/`#` matching, `{deviceId}` pattern compilation, wildcard-level extraction |
| `logger.ts` | Pino with redaction of passwords, tokens, the database URL, Authorization headers and `?token=` in URLs |
| `shutdown.ts` | SIGINT/SIGTERM/SIGBREAK/PM2 `shutdown` message handling with a hard timeout |
| `metrics.ts` | prom-client registry ([§31](#31-monitoring-and-alerting)) plus `runtime` counters reused by `/api/mqtt/statistics` |

## 10. Message lifecycle (end to end)

```mermaid
sequenceDiagram
  autonumber
  participant D as Sensor
  participant B as Broker
  participant C as MqttConnectionManager
  participant H as MqttMessageHandler
  participant S as DurableSpool
  participant Q as BoundedQueue
  participant W as Ingestion worker
  participant P as MessageProcessor
  participant DB as PostgreSQL
  participant WS as WebSocketHub

  D->>B: PUBLISH BMS-TEST {"TandoorQ":3,"TandoorT":"Ready to Serve",...}
  B->>C: PUBLISH (QoS 1)
  C->>H: onMessage(packet, done)
  H->>H: envelope {id: UUIDv7, receivedAt}
  H->>S: append (JSONL line)
  H->>Q: enqueue (waits if full = backpressure)
  H-->>B: PUBACK (ack mode "spool")
  W->>Q: take(batch ≤ 100, wait ≤ 20 ms)
  W->>P: prepare() parse, device id, normalize, dedup key
  W->>DB: resolve devices (register per mode, cached 30 s)
  W->>P: finalize() authorization, final status
  W->>DB: BEGIN; insert messages (skip duplicates);<br/>telemetry; counter_status / occupancy / entrance_counts;<br/>update devices.last_seen_at; COMMIT
  W->>S: complete (segment deleted when fully done)
  W->>WS: emit "persisted"
  WS-->>WS: send to matching, authorized clients
```

With `MQTT_ACK_MODE=database`, step "PUBACK" moves to after the COMMIT. This is stronger, but throughput is limited because the broker waits for each commit. If the spool write fails (disk full, permissions), that message automatically falls back to database ack mode and `spool_errors_total` increases.

**Failure branches inside the worker:**

```mermaid
flowchart TD
  A[Batch transaction] -->|ok| Z[complete + emit]
  A -->|transient error| R[retry with backoff<br/>forever, until shutdown] --> A
  A -->|permanent error| I[per-message transaction]
  I -->|ok| Z
  I -->|permanent error| F[store original only<br/>status = failed]
  F -->|ok| Z
  F -->|permanent error| DL[write dead-letter file<br/>mqtt_messages_failed_total++]
  DL -->|cannot write file| K[keep in spool<br/>replayed on restart]
```

## 11. Message processing rules

### 11.1 Device id resolution (first match wins)

1. `DEVICE_ID_TOPIC_MAP` exact topic → fixed id. Production: `BMS-TEST=Cafeteria_Counter_Status`, because the cafeteria topic has no id level.
2. `DEVICE_ID_TOPIC_PATTERNS`, for example `schoolkit/transport/{deviceId}/location`.
3. First `+` level of a matching subscription (`devices/+/telemetry` + `devices/BUS001/telemetry` → `BUS001`).
4. Payload field from `DEVICE_ID_PAYLOAD_FIELDS` (default `deviceId`, `device_id`, `deviceID`).

Candidates that fail `DEVICE_ID_REGEX` are skipped with an issue. A topic/payload mismatch is recorded as a warning, and the topic value is used.

### 11.2 Deduplication

`dedup_key = SHA-256(deviceId or "topic:<topic>" + NUL + payload message id)`, only when the payload carries one of `MESSAGE_ID_FIELDS`. The unique index on `dedup_key`, together with `INSERT … ON CONFLICT DO NOTHING` (`skipDuplicates`), stores a redelivery once. Spool replays are deduplicated by the primary key (the reception UUID). The cafeteria sensor sends no message id, so its QoS 1 redeliveries can be stored twice; the history queries tolerate this ([§12.3](#123-entrance-flow-algorithm)).

### 11.3 Authorization effect

| Device state | Message stored | Telemetry / BMS rows | Status |
|---|---|---|---|
| Authorized | yes | yes | `processed` / `processed_with_warnings` / `raw_only` / `invalid_payload` |
| Known, not authorized (manual mode, or blocked) | yes | no | `unauthorized_device` |
| Unknown (strict mode) | yes | no | `unknown_device` |
| No device id found | yes | no telemetry; no BMS rows | status from the payload, with a warning when readings were dropped |

## 12. Cafeteria analytics design

### 12.1 Sensor payload format

The cafeteria device (`Cafeteria_Counter_Status`, topic `BMS-TEST`) publishes two kinds of JSON messages. They are recognised by shape, not by topic:

```json
{ "TandoorQ": 0, "TandoorT": "Ready to Serve", "TwoGoodQ": 4, "TwoGoodT": "Serving" }
```

```json
{ "Total_Occupancy": 216, "CafeteriaEntry1_in": 3318, "CafeteriaEntry1_out": 2498,
  "CafeteriaEntry2_in": 1210, "CafeteriaEntry2_out": 1003 }
```

| Pattern | Table | Rule |
|---|---|---|
| `<Name>Q` + `<Name>T` (both present) | `counter_status` (one row per counter) | Queue is rounded to an integer, status is truncated to 128 characters, name to 64 |
| `Total_Occupancy` (case-insensitive) | `cafeteria_occupancy` (one row per message) | |
| `<Entrance>_in` / `<Entrance>_out` | `entrance_counts` (one row per entrance) | Only taken when the message is an occupancy message (has `Total_Occupancy`, or an entrance with both in and out), to avoid false matches |

A new counter or entrance appears in the tables automatically.

### 12.2 Cafeteria ↔ device mapping and the live view

A row in `cafeterias` points to a sensor `device_id`. `config` holds the dashboard layout:

```json
{
  "counters":  [{ "id": "c1", "name": "Two Good", "sensorKey": "TwoGood" }],
  "entrances": [{ "key": "CafeteriaEntry1", "name": "Main gate" }],
  "queueCapacity": 20,
  "entryGates": 2, "exitGates": 2, "layout": "..."
}
```

- `sensorKey` defaults to the name with non-alphanumerics removed ("Two Good" → `TwoGood`). Matching is case-insensitive.
- **Load %** = `min(100, round(queue / queueCapacity × 100))`. The default `queueCapacity` is 20.
- The live view reads the **most recent counter message** and the **most recent occupancy message** of the device. `stale = true` when the newer of the two is older than `DEVICE_OFFLINE_AFTER_SECONDS`, or when there is no data.
- Without `config.counters`, every counter reported by the device is listed, with a humanized name (`TwoGood` → "Two Good").
- Extra keys in `config` are stored as given (`looseObject`), up to 48 KB.

### 12.3 Entrance flow algorithm

Entrance sensors report **cumulative** counters (`Total_Occupancy ≈ Σin − Σout`). The sensor sometimes sends two messages with the same timestamp and slightly lower values (for example 369, then 366). Subtracting consecutive readings would count each such dip and recovery as extra people. The SQL in `CafeteriaRepository.entranceHistory` therefore works as follows:

1. Include the last reading **before** the range (up to 7 days back), so the first increase inside the range is counted.
2. Split each entrance/direction into one series, ordered by `(recorded_at, value)`.
3. Mark a **reset** when a value is below 50 % of the previous value. A reset starts a new segment.
4. Inside a segment, track the **running maximum**. The flow is the increase of that maximum, so dips add nothing and the recovery after a dip is not counted twice.
5. At a reset, the first value of the new segment counts as the increment.
6. Sum the increments per `date_bin` bucket aligned to `STATS_TIMEZONE`.

> Any new entrance or flow analytics must use the same running-maximum approach. To validate the result, compare it with `max − min` of the raw counters over a period without resets.

### 12.4 Bucketing

`date_bin(interval, recorded_at AT TIME ZONE tz, '2000-01-01') AT TIME ZONE tz`. Buckets therefore start on local hour and day boundaries in `STATS_TIMEZONE` (production: `Asia/Kolkata`) and are returned as UTC instants. Empty buckets are **not** returned; the client fills gaps.

## 13. Database design

### 13.1 Entity relationship diagram

```mermaid
erDiagram
  mqtt_messages ||--o{ device_telemetry : "message_id (cascade)"
  mqtt_messages ||--o{ counter_status : "message_id (cascade)"
  mqtt_messages ||--o| cafeteria_occupancy : "message_id = PK (cascade)"
  mqtt_messages ||--o{ entrance_counts : "message_id (cascade)"
  devices ||..o{ mqtt_messages : "device_id (logical, no FK)"
  cafeterias ||..o| devices : "device_id (logical, no FK)"

  mqtt_messages {
    uuid id PK "UUIDv7 at reception"
    text topic
    text device_id
    jsonb payload "parsed JSON or NULL"
    text raw_payload "utf8 or base64"
    varchar raw_encoding
    varchar payload_format "json|text|binary|empty"
    int payload_size
    varchar message_type
    smallint qos
    bool retained
    timestamptz received_at
    timestamptz device_timestamp
    varchar processing_status
    text processing_error
    varchar dedup_key UK
    int persist_attempts
    timestamptz created_at
  }
  devices {
    uuid id PK
    varchar device_id UK
    varchar device_name
    varchar device_type
    timestamptz last_seen_at
    varchar connection_status "online|offline|unknown|reported"
    bool authorized
    varchar registration_source "discovered|auto|manual"
    jsonb metadata
  }
  device_telemetry {
    uuid id PK
    varchar device_id
    uuid message_id FK
    float temperature
    float humidity
    float latitude
    float longitude
    float speed
    float battery_level
    jsonb additional_data
    timestamptz recorded_at
  }
  counter_status {
    bigint id PK
    uuid message_id FK
    varchar device_id
    varchar counter
    int queue_count
    varchar status
    timestamptz recorded_at
  }
  cafeteria_occupancy {
    uuid message_id PK, FK
    varchar device_id
    int total_occupancy
    timestamptz recorded_at
  }
  entrance_counts {
    bigint id PK
    uuid message_id FK
    varchar device_id
    varchar entrance
    int count_in
    int count_out
    timestamptz recorded_at
  }
  cafeterias {
    uuid id PK
    varchar name
    varchar location
    int total_seats
    varchar device_id
    json config
    varchar created_by
  }
  users {
    uuid id PK
    varchar email UK
    varchar name
    varchar password_hash
    varchar role "viewer|admin"
    timestamptz last_login_at
  }
  mqtt_subscriptions {
    uuid id PK
    text topic UK
    smallint qos
    bool enabled
    varchar created_by
  }
```

`device_id` columns are deliberately **not** foreign keys. Messages must be storable for unknown devices and before the device row exists, and a cafeteria may point to a device that has not reported yet.

### 13.2 Indexes (query → index)

| Query | Index |
|---|---|
| Messages by device, newest first | `mqtt_messages (device_id, received_at DESC)` |
| Messages by topic / prefix | `mqtt_messages (topic, received_at DESC)` |
| Latest messages, date ranges, "today" | `mqtt_messages (received_at DESC)` |
| Problem messages | `mqtt_messages (processing_status, received_at DESC)` |
| Dedup | unique `mqtt_messages (dedup_key)` |
| Device telemetry / last known values | `device_telemetry (device_id, recorded_at DESC)` |
| Cafeteria live + history | `counter_status (device_id, recorded_at DESC)`, `cafeteria_occupancy (device_id, recorded_at DESC)`, `entrance_counts (device_id, entrance, recorded_at DESC)` |
| Cascades | `(message_id)` on every child table |
| Device list / offline sweep | `devices (last_seen_at DESC)`, `devices (authorized)` |

### 13.3 Migrations

| Migration | Contents |
|---|---|
| `20261203103353_init` | `mqtt_messages`, `devices`, `device_telemetry`, `mqtt_subscriptions` |
| `20261207060000_bms_tables` | `counter_status`, `cafeteria_occupancy`, `entrance_counts` |
| `20261207120000_cafeterias_users` | `cafeterias`, `users` |

Use `npx prisma migrate dev` in development and `npx prisma migrate deploy` in production, with an admin connection string. The application role needs only `SELECT, INSERT, UPDATE, DELETE` (see README §3).

## 14. Startup and shutdown

### 14.1 Startup sequence (`application.start()`)

1. `server.ts` loads `.env`, validates it (exit 1 on error) and creates the logger.
2. `createApplication` builds every component (no I/O yet, apart from reading certificate files).
3. Ping PostgreSQL (5 s timeout):
   - reachable → verify `TimeZone = UTC` and encoding `UTF8`, or fail startup with a fix-it message;
   - unreachable → log a warning and verify in the background once it is reachable. A settings error found then is fatal.
4. `spool.open()`: create directories, check writability, queue leftover segments for replay.
5. `ingestion.start()`: start the workers and the replay task. `devices.startOfflineSweeper()`.
6. HTTP server `listen(HOST, PORT)`.
7. `mqtt.start(handler)`: connect. Subscriptions are applied on every `connected` event.
8. Load runtime subscriptions from the database (retried while PostgreSQL is down).
9. `ready = true`, so `/api/health/ready` can return 200.

The spool and workers start **before** MQTT so that the first message always has somewhere to go. HTTP starts before MQTT so health checks work during a slow broker connection.

### 14.2 Shutdown sequence

Triggered by SIGINT, SIGTERM, SIGBREAK (Windows) or PM2's `shutdown` message; idempotent.

1. `ready = false`; abort background tasks; stop the offline sweeper.
2. `mqtt.stop()`: DISCONNECT. The persistent session keeps queueing at the broker.
3. `ingestion.stop(SHUTDOWN_TIMEOUT_MS)`: close the queue, let the workers drain. On timeout, abort retries; unfinished messages stay in the spool.
4. Close the spool, the WebSocket clients (code 1001), the HTTP server and the database pool.

A hard exit happens at `SHUTDOWN_TIMEOUT_MS + 15 s`. PM2's `kill_timeout` (45 s) must be longer than that.

## 15. Reliability design

| Threat | Mitigation | Residual risk |
|---|---|---|
| Process crash after ack | Spool written before ack; replay on start | Without `SPOOL_FSYNC`, an OS crash or power loss can lose the last few milliseconds |
| PostgreSQL down | Unlimited transient retries; spool keeps growing; broker queue holds the rest under backpressure | Spool disk can fill up during a very long outage, so monitor it |
| Broker down | Reconnect with backoff; persistent session | Broker-side queue limits apply |
| Slow database / burst | Bounded queue → withheld acks → mqtt.js stops reading the socket | Broker must buffer (configure its limits) |
| Poison message | Per-message fallback → `failed` status → dead-letter file | Manual inspection needed |
| QoS 1 redelivery | Dedup key (when the payload has a message id) | Duplicates for payloads without an id (cafeteria sensor); analytics tolerate them |
| Replay after crash | Primary key = reception UUID; `skipDuplicates`; `last_seen_at` never moves backwards | — |
| Concurrent workers deadlocking | Sorted device updates; deadlocks are classified as transient and retried | — |
| Duplicate instance | Documented constraint; broker disconnects duplicates (visible as constant reconnects) | Operational |

## 16. Security architecture

| Area | Control |
|---|---|
| Broker transport | `mqtts://` with CA verification (`MQTT_REJECT_UNAUTHORIZED=true`); X.509 client certificate for AWS IoT; insecure non-local transport refused in production |
| API authentication | HS256 JWT, `API_AUTH_SECRET` ≥ 32 characters, issuer and audience validated; tokens expire (`AUTH_TOKEN_TTL` for logins, `--expires` for CLI tokens) |
| Authorization | Role-based (`viewer`, `admin`, `metrics`); viewers cannot see unauthorized devices over REST or WebSocket |
| Passwords | scrypt with a per-user salt, constant-time comparison, a dummy hash for unknown emails (prevents user enumeration through timing) |
| Brute force | Login/register limited to `AUTH_RATE_LIMIT_MAX` per IP per minute; global limit `RATE_LIMIT_MAX` per `RATE_LIMIT_WINDOW_MS` |
| Input validation | Zod schemas on every body, query and path parameter; device id regex; topic filter validation; size limits (body 64 KB, metadata 16 KB, cafeteria config 48 KB, WebSocket frame 64 KB) |
| Injection | Prisma parameterized queries; raw SQL uses tagged templates (bound parameters) only |
| HTTP hardening | Helmet headers; CORS allowlist (no `*` in production); `TRUST_PROXY` only behind a proxy |
| Information leakage | Generic 500 responses with a `requestId`; health endpoints expose no secrets; log redaction; payload logging off by default |
| Database | Least-privilege application role; migrations run with a separate admin role |
| Secrets at rest | `.env` and `certs/` are git-ignored and excluded from the Docker build context |

## 17. Key design decisions

| # | Decision | Alternatives considered | Rationale |
|---|---|---|---|
| D1 | Local file spool as a write-ahead log, acknowledging after the spool write | Ack after DB commit only; external queue (Redis/Kafka) | Survives crashes and DB outages with no extra infrastructure; DB ack mode is still available when stronger guarantees are needed |
| D2 | UUIDv7 assigned at reception as the primary key | DB-generated ids | Makes replay idempotent; time-ordered ids keep B-tree inserts local |
| D3 | Store every message, even invalid or unauthorized | Reject bad messages | Auditability and reprocessing; no silent data loss |
| D4 | Topic is authoritative for the device id | Trust the payload | Broker ACLs can enforce topics; nothing enforces payload contents |
| D5 | BMS extraction by payload shape | Per-topic schemas | Sensors add counters and entrances without code changes |
| D6 | Running-maximum flow calculation in SQL | Consecutive differences; computing in Node | Robust to sensor jitter and resets; one indexed query per request |
| D7 | Fastify + Zod type provider | Express + manual validation | One schema gives validation, TypeScript types and OpenAPI |
| D8 | Manual constructor injection in a composition root | DI container | Small codebase; explicit wiring is easy to follow and to replace in tests |
| D9 | Tests against a real broker (aedes) and a real PostgreSQL (embedded-postgres) | Mocks | The reliability guarantees can only be verified against real protocol and SQL behaviour |
| D10 | `device_id` without foreign keys | FK to `devices` | Messages must be storable before or without a device row |

## 18. Extension points

| To add… | Change |
|---|---|
| A new telemetry metric column | Prisma schema + migration; aliases in `telemetry.normalizer.ts`; range in `payload.validator.ts`; `TelemetryService.toRows`; `lastKnownValues` SQL |
| A new BMS payload type | `bms.extractor.ts` (recognition), a new table + migration, `toBmsRows` / `BmsRepository`, then queries in `CafeteriaRepository` |
| A new REST endpoint | Route file in `src/routes` with a Zod schema and `requireRole`; register it in `app.ts`; logic in a service; data access in a repository |
| A scaled-out queue | Implement `IngestQueue` (`bounded-queue.ts`) on Redis/BullMQ; or use MQTT 5 shared subscriptions (`$share/group/topic`) with one client id per instance |
| A new role | `ROLES` in `auth.middleware.ts` and `scripts/create-token.mjs`; `USER_ROLES` in `auth.service.ts` |
| Data retention | Scheduled `DELETE` by `received_at` (cascades to child tables), or partition `mqtt_messages` by month |

---

# Part III — API Reference

## 19. Conventions

| Topic | Convention |
|---|---|
| Base URL | `http(s)://<host>:<PORT>` (default port 3000). All REST paths start with `/api`. The dashboard's Vite dev server proxies `/api` to `:3000`. |
| Format | JSON request and response bodies, UTF-8. Timestamps are ISO-8601 UTC (`2026-12-07T10:30:00.000Z`). |
| Authentication | `Authorization: Bearer <JWT>` on every endpoint except health, login and register. |
| Roles | `viewer` < `admin`. `admin` passes every role check, including `metrics`. `metrics` can call only `/api/metrics`. |
| Success envelope | Single resource: `{ "data": … }`. Lists: `{ "data": [...], "pagination": { "page", "limit", "total", "totalPages" } }`. `204 No Content` for deletes. |
| Pagination | `page` (≥ 1, default 1), `limit` (1–500, default 50). Results are newest first. |
| Date filters | `startDate`, `endDate`, inclusive, ISO-8601. Include the offset (for example `+05:30`) or `Z`. |
| Request id | Every response is correlated with a request id (UUIDv7, or the client's `X-Request-Id`). It is returned in error bodies. |
| Rate limiting | `RATE_LIMIT_MAX` requests per `RATE_LIMIT_WINDOW_MS` per IP (default 300/min); auth endpoints `AUTH_RATE_LIMIT_MAX`/min (default 20). Exceeding the limit returns `429 RATE_LIMITED` with `x-ratelimit-*` / `retry-after` headers. |
| CORS | Only origins listed in `CORS_ORIGINS`. Methods: GET, POST, PATCH, DELETE, OPTIONS. Headers: Authorization, Content-Type, X-Request-Id. |
| OpenAPI | Swagger UI at `/docs`, JSON at `/docs/json` (when `SWAGGER_ENABLED`). |

**Error body** (every error):

```json
{
  "error": {
    "statusCode": 400,
    "code": "VALIDATION_ERROR",
    "message": "Request validation failed",
    "details": [{ "location": "querystring", "path": "limit", "message": "Too big: expected number to be <=500" }]
  },
  "requestId": "01938a6e-2f4b-7c3a-9d1e-5b6c7d8e9f00"
}
```

`details` is present only for validation errors. All codes are listed in [Appendix B](#b-error-code-catalogue).

## 20. Endpoint summary

| Method | Path | Role | Purpose |
|---|---|---|---|
| POST | `/api/auth/login` | public | Sign in, receive a token |
| POST | `/api/auth/register` | public | Create a viewer account |
| GET | `/api/auth/me` | viewer | Current user |
| GET | `/api/cafeterias` | viewer | List cafeterias with current occupancy |
| POST | `/api/cafeterias` | admin | Create a cafeteria |
| GET | `/api/cafeterias/:id` | viewer | One cafeteria |
| PATCH | `/api/cafeterias/:id` | admin | Update a cafeteria |
| DELETE | `/api/cafeterias/:id` | admin | Delete a cafeteria |
| GET | `/api/cafeterias/:id/live` | viewer | Live occupancy, counters, entrances |
| GET | `/api/cafeterias/:id/occupancy/history` | viewer | Occupancy per bucket |
| GET | `/api/cafeterias/:id/counters/history` | viewer | Queue length per counter per bucket |
| GET | `/api/cafeterias/:id/entrances/history` | viewer | People in/out per entrance per bucket |
| GET | `/api/mqtt/messages` | viewer | List stored messages |
| GET | `/api/mqtt/messages/:id` | viewer | One message with telemetry |
| GET | `/api/mqtt/statistics` | viewer | Aggregate statistics |
| GET | `/api/mqtt/subscriptions` | viewer | Topic subscriptions and state |
| POST | `/api/mqtt/subscriptions` | admin | Add a runtime subscription |
| DELETE | `/api/mqtt/subscriptions?topic=` | admin | Remove a runtime subscription |
| GET | `/api/devices` | viewer | List devices |
| POST | `/api/devices` | admin | Register a device |
| GET | `/api/devices/:deviceId` | viewer | Device details |
| PATCH | `/api/devices/:deviceId` | admin | Update / authorize / block |
| GET | `/api/devices/:deviceId/messages` | viewer | Messages of a device |
| GET | `/api/devices/:deviceId/telemetry` | viewer | Normalized telemetry of a device |
| GET | `/api/devices/:deviceId/latest` | viewer | Latest message, telemetry, last known values |
| GET | `/api/metrics` | metrics | Prometheus metrics |
| GET | `/api/health` | public | Liveness + component status |
| GET | `/api/health/ready` | public | Readiness (200 / 503) |
| GET (upgrade) | `/ws?token=` | viewer | Real-time stream |

## 21. Authentication endpoints

### POST `/api/auth/login`

Rate-limited to `AUTH_RATE_LIMIT_MAX` per IP per minute.

| Body field | Type | Rules |
|---|---|---|
| `email` | string | Valid email; trimmed and lower-cased |
| `password` | string | 1–200 characters |

`200 OK`

```json
{
  "data": {
    "token": "eyJhbGciOiJIUzI1NiIs...",
    "expiresAt": "2026-12-08T22:15:00.000Z",
    "user": { "id": "6f1c...", "email": "admin@example.com", "name": "Admin", "role": "admin" }
  }
}
```

Errors: `401 INVALID_CREDENTIALS` (same response for unknown email and wrong password), `400 VALIDATION_ERROR`, `429 RATE_LIMITED`.

The token's claims are `{ sub: <user id>, role, iss, aud, iat, exp }`. The role is fixed when the token is issued: changing a user's role takes effect at their next login.

### POST `/api/auth/register`

| Body field | Type | Rules |
|---|---|---|
| `name` | string | 1–255 characters |
| `email` | string | Valid email, unique |
| `password` | string | 8–200 characters |

`201 Created` → `{ "data": { "id", "email", "name", "role": "viewer" } }`. The response contains no token; call login next.

Errors: `403 REGISTRATION_DISABLED` (when `AUTH_REGISTRATION_ENABLED=false`), `409 ALREADY_EXISTS`, `400`, `429`.

### GET `/api/auth/me`  ·  viewer

`200` → `{ "data": { "id", "email", "name", "role" } }`. For CLI-issued service tokens (no user account): `{ "id": <sub>, "email": null, "name": <sub>, "role": <role> }`.

## 22. Cafeteria endpoints

### Cafeteria object

```json
{
  "id": "3b0f5c2e-....",
  "name": "Main Cafeteria - Block A",
  "location": "Building A",
  "totalSeats": 782,
  "deviceId": "Cafeteria_Counter_Status",
  "config": {
    "counters": [{ "id": "tandoor", "name": "Tandoor", "sensorKey": "Tandoor" }],
    "entrances": [{ "key": "CafeteriaEntry1", "name": "Entry 1" }],
    "queueCapacity": 20
  },
  "createdAt": "2026-12-07T09:00:00.000Z",
  "updatedAt": "2026-12-07T09:00:00.000Z"
}
```

### GET `/api/cafeterias`  ·  viewer

`200` → `{ "data": [ Cafeteria & { "currentOccupancy": 216 | null, "lastUpdatedAt": "…" | null } ] }`, ordered by creation time.

### POST `/api/cafeterias`  ·  admin

| Field | Type | Rules |
|---|---|---|
| `name` | string | 1–255, unique (case-insensitive), required |
| `totalSeats` | integer | 0–1,000,000, required |
| `location` | string | ≤ 255, default `""` |
| `deviceId` | string \| null | Device id format |
| `config.counters[]` | `{ id?, name, sensorKey? }` | ≤ 50, names unique (case-insensitive); `sensorKey` matches `[A-Za-z0-9_.-]{1,64}` |
| `config.entrances[]` | `{ key, name? }` | ≤ 50 |
| `config.queueCapacity` | integer | 1–10,000 (queue length that equals 100 % load) |
| `config.entryGates`, `config.exitGates` | integer | 0–100 |
| `config.layout` | string | ≤ 255 |
| other `config` keys | any | Stored as given; whole config ≤ 48 KB |

`201` → `{ "data": Cafeteria }`. Errors: `409 ALREADY_EXISTS`, `400`.

### GET `/api/cafeterias/:id`  ·  viewer

`200` → `{ "data": Cafeteria }`. `404 NOT_FOUND`; `400` if `id` is not a UUID.

### PATCH `/api/cafeterias/:id`  ·  admin

Any subset of the create fields (at least one). `config` is **replaced as a whole**, not merged. `200` → `{ "data": Cafeteria }`. Errors: `404`, `409`, `400`.

### DELETE `/api/cafeterias/:id`  ·  admin

`204`. Sensor data is kept. `404` if the cafeteria does not exist.

### GET `/api/cafeterias/:id/live`  ·  viewer

```json
{
  "data": {
    "cafeteriaId": "3b0f5c2e-....",
    "deviceId": "Cafeteria_Counter_Status",
    "currentOccupancy": 216,
    "occupancyUpdatedAt": "2026-12-08T06:30:12.000Z",
    "countersUpdatedAt": "2026-12-08T06:30:10.000Z",
    "stale": false,
    "queueCapacity": 20,
    "counters": [
      { "id": "tandoor", "name": "Tandoor", "sensorKey": "Tandoor", "queue": 3, "status": "Ready to Serve", "load": 15, "recordedAt": "2026-12-08T06:30:10.000Z" },
      { "id": "twogood", "name": "Two Good", "sensorKey": "TwoGood", "queue": null, "status": "Serving", "load": null, "recordedAt": "2026-12-08T06:30:10.000Z" }
    ],
    "entrances": [
      { "key": "CafeteriaEntry1", "name": "Entry 1", "totalIn": 3318, "totalOut": 2498, "recordedAt": "2026-12-08T06:30:12.000Z" }
    ]
  }
}
```

- `queue` / `load` are `null` when there is no reading or the reading is outside `0..MAX_VALID_QUEUE`.
- `totalIn` / `totalOut` are the sensor's **cumulative** counters. Use the history endpoint for flows.
- A cafeteria without `deviceId` returns `stale: true`, configured counters with `null` values, and no entrances.

### History endpoints  ·  viewer

`GET /api/cafeterias/:id/occupancy/history`, `/counters/history` and `/entrances/history` share the same query:

| Query | Type | Rules |
|---|---|---|
| `start` | ISO-8601 | Required, inclusive |
| `end` | ISO-8601 | Required, inclusive, after `start` |
| `interval` | `1m` \| `5m` \| `15m` \| `30m` \| `1h` \| `1d` | Default `1h` |

Limits: range ≤ 92 days and ≤ 10,000 buckets, otherwise `400 INVALID_RANGE`. Only buckets that contain data are returned.

Example: `GET /api/cafeterias/3b0f…/occupancy/history?start=2026-12-08T08:00:00%2B05:30&end=2026-12-08T14:00:00%2B05:30&interval=15m`

**Occupancy** response:

```json
{ "data": [
  { "timestamp": "2026-12-08T02:30:00.000Z", "totalOccupancy": 182.47, "min": 160, "max": 205, "count": 45 }
] }
```

**Counters** response (queue readings outside `0..MAX_VALID_QUEUE` are excluded):

```json
{ "data": {
  "counters": [{ "key": "Tandoor", "name": "Tandoor" }, { "key": "TwoGood", "name": "Two Good" }],
  "buckets": [
    { "timestamp": "2026-12-08T02:30:00.000Z",
      "values": { "Tandoor": { "avg": 2.4, "min": 0, "max": 6, "count": 45 },
                  "TwoGood": { "avg": 4.1, "min": 1, "max": 9, "count": 45 } } }
  ]
} }
```

**Entrances** response (people who passed through in that bucket, see [§12.3](#123-entrance-flow-algorithm)):

```json
{ "data": {
  "entrances": [{ "key": "CafeteriaEntry1", "name": "Entry 1" }, { "key": "CafeteriaEntry2", "name": "Cafeteria Entry 2" }],
  "buckets": [
    { "timestamp": "2026-12-08T02:30:00.000Z",
      "values": { "CafeteriaEntry1": { "in": 57, "out": 31 }, "CafeteriaEntry2": { "in": 12, "out": 9 } } }
  ]
} }
```

## 23. Message endpoints

### GET `/api/mqtt/messages`  ·  viewer

| Query | Description |
|---|---|
| `page`, `limit` | Pagination |
| `deviceId` | Exact device id |
| `topic` | Exact topic, `prefix/#`, or `#`. `+` is not allowed |
| `startDate`, `endDate` | Filter on `receivedAt` |
| `processingStatus` | One of [Appendix C](#c-processing-status-reference) |
| `includeRaw` | `true` to include `rawPayload` (default `false`) |

**Message object:**

| Field | Type | Notes |
|---|---|---|
| `id` | UUID | UUIDv7 assigned on receipt |
| `topic` | string | |
| `deviceId` | string \| null | |
| `payload` | any \| null | Parsed JSON, or null for non-JSON payloads |
| `rawPayload` | string | Only with `includeRaw=true` (list) or always (single message) |
| `rawEncoding` | `utf8` \| `base64` | |
| `payloadFormat` | `json` \| `text` \| `binary` \| `empty` | |
| `payloadSize` | int | Bytes |
| `messageType` | string \| null | From the payload, otherwise the last topic level |
| `qos`, `retained` | int, bool | |
| `receivedAt` | timestamp | Server reception time |
| `deviceTimestamp` | timestamp \| null | From the payload |
| `processingStatus`, `processingError` | string, string \| null | |
| `persistAttempts` | int | > 1 means it was stored after retries |
| `createdAt` | timestamp | Database insert time |

### GET `/api/mqtt/messages/:id`  ·  viewer

`200` → `{ "data": Message & { "rawPayload", "dedupKey", "telemetry": [TelemetryRow] } }`. `404` if not found.

## 24. Device endpoints

**Device object:** `id`, `deviceId`, `deviceName`, `deviceType`, `lastSeenAt`, `connectionStatus`, `authorized`, `registrationSource`, `metadata`, `createdAt`, `updatedAt`.

**Telemetry row:** `id`, `deviceId`, `messageId`, `temperature`, `humidity`, `latitude`, `longitude`, `speed`, `batteryLevel`, `additionalData`, `recordedAt`, `createdAt` (metric fields are nullable).

| Endpoint | Details |
|---|---|
| `GET /api/devices` | Query: `page`, `limit`, `search` (case-insensitive match on id or name), `connectionStatus`, `authorized` (admin only; viewers always get authorized devices only). Sorted by `lastSeenAt` desc. |
| `POST /api/devices` (admin) | Body: `deviceId` (required), `deviceName?`, `deviceType?`, `authorized` (default `true`), `metadata?` (object ≤ 16 KB). `201`; `409 ALREADY_EXISTS`. `registrationSource` is set to `manual`. |
| `GET /api/devices/:deviceId` | `404` for unknown devices, and for unauthorized devices when the caller is not an admin |
| `PATCH /api/devices/:deviceId` (admin) | Any of `deviceName`, `deviceType` (nullable), `authorized`, `metadata`. `authorized: false` blocks the device; `true` approves it. Takes effect within the 30 s device cache. |
| `GET /api/devices/:deviceId/messages` | Same query as the message list, minus `deviceId` and `topic` |
| `GET /api/devices/:deviceId/telemetry` | `page`, `limit`, `startDate`, `endDate` (on `recordedAt`) |
| `GET /api/devices/:deviceId/latest` | `{ device, latestMessage, latestTelemetry, lastKnownValues: { <metric>: { value, recordedAt } } }` |

## 25. Subscription endpoints

**Subscription object:** `{ topic, qos, source: "env" | "database", status: "pending" | "active" | "failed", grantedQos, lastError, subscribedAt }`.

| Endpoint | Details |
|---|---|
| `GET /api/mqtt/subscriptions` | Every topic and its live state |
| `POST /api/mqtt/subscriptions` (admin) | Body `{ "topic": "devices/+/telemetry", "qos": 1 }` (`qos` default 1). `201`. Errors: `400 INVALID_TOPIC`, `403 TOPIC_NOT_ALLOWED` (`$` topics or outside the allowed prefixes), `409 ALREADY_SUBSCRIBED` (topic is in `MQTT_TOPICS`) |
| `DELETE /api/mqtt/subscriptions?topic=<url-encoded>` (admin) | `204`. Errors: `404 NOT_FOUND`, `409 STATIC_SUBSCRIPTION` (env topics are changed through configuration only) |

## 26. Statistics, metrics and health

### GET `/api/mqtt/statistics`  ·  viewer

Cached for 5 s, except `mqtt` and `runtime`, which are live.

```json
{ "data": {
  "totalMessages": 120345, "successfullyPersistedMessages": 120345, "successfullyProcessedMessages": 120300,
  "failedMessages": 2, "unauthorizedDeviceMessages": 43,
  "messagesByStatus": { "processed": 120290, "processed_with_warnings": 10, "invalid_payload": 2, "unauthorized_device": 43 },
  "messagesToday": 8123, "todayTimezone": "Asia/Kolkata",
  "totalDevices": 1, "authorizedDevices": 1, "activeDevices": 1, "inactiveDevices": 0,
  "lastMessageReceivedAt": "2026-12-08T06:30:12.000Z",
  "mqtt": { "connected": true, "state": "connected", "reconnectCount": 0, "lastConnectedAt": "…" },
  "runtime": { "receivedSinceStart": 812, "persistedSinceStart": 812, "duplicatesSinceStart": 0,
               "deadLetteredSinceStart": 0, "databaseErrorsSinceStart": 0, "queueDepth": 0, "lastPersistedAt": "…" },
  "generatedAt": "2026-12-08T06:30:14.000Z"
} }
```

"Processed" counts `processed`, `processed_with_warnings` and `raw_only`. "Failed" counts `invalid_payload` and `failed`. "Active" means seen within `DEVICE_OFFLINE_AFTER_SECONDS`.

### GET `/api/metrics`  ·  metrics (or admin)

Prometheus text exposition. Metric list in [§31](#31-monitoring-and-alerting).

### GET `/api/health` and `/api/health/ready`  ·  public

```json
{
  "status": "ok",
  "mqtt": { "connected": true, "state": "connected", "lastConnectedAt": "…", "reconnectCount": 0 },
  "database": { "connected": true },
  "ingestion": { "queueDepth": 0 },
  "uptimeSeconds": 86400,
  "timestamp": "2026-12-08T06:30:14.000Z"
}
```

`/api/health` always returns 200 while the process is alive (`status` is `ok` or `degraded`). `/api/health/ready` returns 200 only when both MQTT and PostgreSQL are connected and startup has finished; otherwise it returns 503 with the same body.

## 27. WebSocket API

**Connect:** `ws(s)://<host>/ws?token=<JWT>`. An `Authorization: Bearer` header is also accepted by non-browser clients. Roles `viewer` and `admin` are allowed; `metrics` is refused.

Handshake failures: `401` (missing or invalid token), `403` (metrics role), `503 TOO_MANY_CLIENTS` (`WS_MAX_CLIENTS` reached).

**Client → server** (text frames, JSON):

| Message | Effect |
|---|---|
| `{"action":"subscribe","deviceIds":["Cafeteria_Counter_Status"],"topics":["BMS-TEST"]}` | Adds device ids and/or topic filters (`+`, `#` allowed; `#` = everything). At most `WS_MAX_SUBSCRIPTIONS` in total per connection |
| `{"action":"unsubscribe","deviceIds":[...],"topics":[...]}` | Removes them |
| `{"action":"ping"}` | Server replies with `pong` |

**Server → client:**

| Event | Data |
|---|---|
| `connected` | `{ clientId, role }` sent on open |
| `subscribed` | `{ deviceIds, topics }`: the full current subscription set after each change |
| `mqtt_message` | Sent after the PostgreSQL commit: `{ messageId, deviceId, topic, messageType, processingStatus, <flattened first-reading metrics>, receivedAt, deviceTimestamp, telemetry: [...], payload }` |
| `pong` | `{ at }` |
| `error` | `{ code: INVALID_MESSAGE \| INVALID_TOPIC \| TOO_MANY_SUBSCRIPTIONS, message }` |

**Delivery semantics:** at most once, in commit order per worker (not globally ordered across workers). Events are dropped for a client whose send buffer exceeds `WS_MAX_BUFFERED_BYTES`. The server pings every `WS_HEARTBEAT_MS` and terminates clients that miss a heartbeat. On shutdown, clients receive close code 1001. Clients should reconnect with backoff and catch up through REST.

**Example (browser):**

```js
const ws = new WebSocket(`wss://bms.example.com/ws?token=${token}`);
ws.onopen = () => ws.send(JSON.stringify({ action: 'subscribe', deviceIds: ['Cafeteria_Counter_Status'] }));
ws.onmessage = (e) => {
  const msg = JSON.parse(e.data);
  if (msg.event === 'mqtt_message') {
    // msg.data.payload has the raw sensor fields, e.g. Total_Occupancy or TandoorQ;
    // refresh the dashboard, or call GET /api/cafeterias/:id/live
  }
};
```

---

# Part IV — Configuration, Operations and Testing

## 28. Configuration reference

All settings are environment variables, read from `.env` at startup and validated by `src/config/env.ts`. Booleans accept `true/false/1/0/yes/no/on/off`. [.env.example](../.env.example) has a commented template.

### 28.1 Core and database

| Variable | Default | Description |
|---|---|---|
| `NODE_ENV` | `development` | `development` \| `production` \| `test`. Production enables extra safety checks and turns Swagger off |
| `HOST` / `PORT` | `0.0.0.0` / `3000` | HTTP bind address |
| `LOG_LEVEL` | `info` | `fatal`…`trace`, `silent` |
| `LOG_PAYLOADS` | `false` | Log payload contents (first 1,000 characters) at debug level |
| `TRUST_PROXY` | `false` | Trust `X-Forwarded-*` (set when behind a reverse proxy) |
| `DATABASE_URL` | **required** | `postgresql://user:pass@host:5432/db` |
| `DB_POOL_MAX` | `10` | Maximum pool connections |
| `DB_POOL_CONNECTION_TIMEOUT_MS` | `10000` | Wait for a free connection before failing (retried as transient) |
| `DB_POOL_IDLE_TIMEOUT_MS` | `30000` | Idle connection lifetime |
| `DB_STATEMENT_TIMEOUT_MS` | `30000` | Per-statement timeout (0 = none) |

### 28.2 MQTT

| Variable | Default | Description |
|---|---|---|
| `MQTT_BROKER_URL` | **required** | `mqtt://`, `mqtts://`, `ws://`, `wss://` |
| `MQTT_PORT`, `MQTT_PROTOCOL` | — | Optional overrides of the URL |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | — | Broker credentials |
| `MQTT_CLIENT_ID` | generated | Must be stable and unique per instance (persistent sessions; AWS IoT policies) |
| `MQTT_PROTOCOL_VERSION` | `4` | `3`, `4` (3.1.1), `5` |
| `MQTT_KEEPALIVE` | `60` | Seconds |
| `MQTT_CLEAN` | `false` | `false` = persistent session |
| `MQTT_SESSION_EXPIRY_SECONDS` | `86400` | MQTT 5 session expiry |
| `MQTT_RECONNECT_PERIOD` / `_MAX_PERIOD` | `5000` / `60000` | Backoff bounds (ms) |
| `MQTT_CONNECT_TIMEOUT` | `30000` | ms |
| `MQTT_QOS` | `1` | Default subscription QoS |
| `MQTT_TOPICS` | — | Comma-separated filters, optional `:qos` suffix |
| `MQTT_CA_FILE`, `MQTT_CERT_FILE`, `MQTT_KEY_FILE` | — | TLS / mutual TLS files (cert and key go together) |
| `MQTT_REJECT_UNAUTHORIZED` | `true` | Verify the broker certificate |
| `MQTT_ALLOW_INSECURE` | `false` | Allow plaintext to non-local brokers in production |
| `MQTT_ACK_MODE` | `spool` | `spool` \| `database` ([§10](#10-message-lifecycle-end-to-end)) |
| `MQTT_SUBSCRIPTION_ALLOWED_PREFIXES` | — | Restricts runtime subscriptions |

### 28.3 Processing and devices

| Variable | Default | Description |
|---|---|---|
| `DEVICE_ID_TOPIC_MAP` | — | `topic=deviceId` pairs for topics without an id level |
| `DEVICE_ID_TOPIC_PATTERNS` | — | Patterns with `{deviceId}` |
| `DEVICE_ID_PAYLOAD_FIELDS` | `deviceId,device_id,deviceID` | Payload fields to read the device id from |
| `DEVICE_ID_REGEX` | `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$` | Valid device id |
| `DEVICE_REGISTRATION_MODE` | `manual` | `auto` \| `manual` \| `strict` |
| `DEVICE_OFFLINE_AFTER_SECONDS` | `300` | Offline sweep threshold; also the cafeteria `stale` threshold and the "active device" window |
| `MAX_VALID_QUEUE` | `100` | Upper bound of a plausible counter queue reading |
| `MESSAGE_ID_FIELDS` | `messageId,message_id,msgId` | Payload fields used for deduplication |
| `MAX_PAYLOAD_BYTES` | `1048576` | Larger payloads are stored raw without parsing |
| `MAX_READINGS_PER_MESSAGE` | `500` | Cap on normalized readings per message |
| `MAX_CLOCK_SKEW_SECONDS` | `86400` | Reject device timestamps further in the future than this |

### 28.4 Ingestion pipeline

| Variable | Default | Description |
|---|---|---|
| `INGEST_QUEUE_MAX` | `10000` | In-memory queue capacity (backpressure threshold) |
| `INGEST_CONCURRENCY` | `4` | Worker count. Keep it below `DB_POOL_MAX` |
| `INGEST_BATCH_SIZE` | `100` | Messages per transaction |
| `INGEST_BATCH_WAIT_MS` | `20` | Maximum wait to fill a batch |
| `INGEST_RETRY_BASE_MS` / `_MAX_MS` | `500` / `30000` | Retry backoff bounds |
| `SPOOL_DIR` | `./data/spool` | Persistent directory |
| `SPOOL_FSYNC` | `false` | fsync every message |
| `SPOOL_SEGMENT_MAX_ENTRIES` | `5000` | Segment rotation size |
| `SHUTDOWN_TIMEOUT_MS` | `30000` | Drain budget on shutdown |

### 28.5 API, auth and WebSocket

| Variable | Default | Description |
|---|---|---|
| `API_AUTH_SECRET` | **required**, ≥ 32 characters | JWT signing key. Rotating it invalidates every token |
| `JWT_ISSUER` / `JWT_AUDIENCE` | `mqtt-postgres-server` / `mqtt-postgres-api` | Claims checked on every token |
| `AUTH_REGISTRATION_ENABLED` | `true` | Public self-registration of viewer accounts |
| `AUTH_TOKEN_TTL` | `12h` | Login token lifetime (`30m`, `12h`, `7d`) |
| `AUTH_RATE_LIMIT_MAX` | `20` | Login/register attempts per IP per minute |
| `CORS_ORIGINS` | — (none) | Exact browser origins |
| `RATE_LIMIT_MAX` / `RATE_LIMIT_WINDOW_MS` | `300` / `60000` | Global rate limit per IP |
| `SWAGGER_ENABLED` | on outside production | `/docs` |
| `STATS_TIMEZONE` | `UTC` | IANA zone for "today" and history buckets (production: `Asia/Kolkata`) |
| `WS_MAX_CLIENTS` | `1000` | Concurrent WebSocket clients |
| `WS_HEARTBEAT_MS` | `30000` | Ping interval |
| `WS_MAX_SUBSCRIPTIONS` | `100` | Per connection |
| `WS_MAX_BUFFERED_BYTES` | `1048576` | Slow-client drop threshold |

### 28.6 Current deployment profile (non-secret values)

| Setting | Value |
|---|---|
| Broker | AWS IoT Core (eu-west-1), `mqtts://…:8883`, X.509 device certificate in `certs/` |
| `MQTT_TOPICS` | `BMS-TEST` |
| `DEVICE_ID_TOPIC_MAP` | `BMS-TEST=Cafeteria_Counter_Status` |
| `DEVICE_REGISTRATION_MODE` | `auto` |
| `STATS_TIMEZONE` | `Asia/Kolkata` |
| Process manager | PM2 (`ecosystem.config.cjs`), running `dist/server.js` |

## 29. Build, run and CLI scripts

| Command | Purpose |
|---|---|
| `npm install` / `npm ci` | Install dependencies |
| `npm run dev` | Development server with watch mode (`tsx`) and pretty logs |
| `npm run build` | `prisma generate` + compile to `dist/` |
| `npm start` | Run `dist/server.js` |
| `npm run typecheck` | Type-check without emitting |
| `npm test` / `npm run test:watch` | Vitest (through `scripts/vitest.mjs`, a Windows drive-letter workaround) |
| `npm run prisma:migrate` / `prisma:deploy` | `prisma migrate dev` / `prisma migrate deploy` |
| `npm run token -- --sub <name> --role viewer\|admin\|metrics --expires 30d` | Issue a service token |
| `npm run user:create -- --email <e> --name "<n>" --role admin [--password <p>]` | Create a dashboard user, or reset an existing user's password / role (prints a generated password if none is given) |
| `npm run seed:cafeteria -- --name "<n>" --location "<l>" --seats <n> --device <deviceId>` | Create a cafeteria, reading counter and entrance names from the device's latest messages |

**Applying a code change in production (PM2):** `npm run build`, then `pm2 restart mqtt-postgres-server`. PM2 runs the compiled `dist/`, so a change has no effect until it is rebuilt.

## 30. Deployment

```mermaid
flowchart LR
  subgraph Host["Application host (Windows / Linux)"]
    PM2[PM2: mqtt-postgres-server<br/>single fork instance] --> APP[dist/server.js :3000]
    APP --- SPOOL[(data/spool)]
    APP --- CERTS[(certs/)]
  end
  RP[Reverse proxy / TLS<br/>optional] --> APP
  APP --> PG[(PostgreSQL :5432)]
  APP -->|mqtts :8883| IOT[(AWS IoT Core)]
  FE[cafeteria-frontend] --> RP
```

**Release procedure**

1. `npm ci && npm run build`
2. `npx prisma migrate deploy` with an admin `DATABASE_URL`
3. `pm2 start ecosystem.config.cjs` (first time) or `pm2 restart mqtt-postgres-server`; then `pm2 save`
4. Check `GET /api/health/ready` → 200, and the logs for `MQTT subscription active`

**Rollback:** redeploy the previous build and restart. Migrations are additive; do not reverse them on production data without a backup.

**Docker:** `docker compose up -d --build` (uses host PostgreSQL through `host.docker.internal`), or `--profile with-postgres` for a bundled database. The container runs `prisma migrate deploy` before starting. The `app-data` volume must persist.

**Production checklist:** `NODE_ENV=production`; strong `API_AUTH_SECRET`; exact `CORS_ORIGINS`; `AUTH_REGISTRATION_ENABLED=false` unless open sign-up is intended; least-privilege DB role; `SPOOL_DIR` on persistent disk; TLS termination for HTTP/WSS with `TRUST_PROXY=true`; database backups; a retention plan; only one instance per `MQTT_CLIENT_ID`.

## 31. Monitoring and alerting

**Prometheus metrics** (`GET /api/metrics`):

| Metric | Type | Meaning |
|---|---|---|
| `mqtt_messages_received_total{qos}` | counter | Received from the broker |
| `mqtt_messages_persisted_total{status}` | counter | Committed to PostgreSQL |
| `mqtt_messages_duplicate_total` | counter | Skipped duplicates |
| `mqtt_messages_failed_total` | counter | Dead-lettered |
| `mqtt_message_validation_failures_total{kind}` | counter | `invalid_payload` / `telemetry_warning` |
| `mqtt_reconnects_total`, `mqtt_connected` | counter, gauge | Broker connectivity |
| `db_errors_total{kind}` | counter | `transient` / `permanent` |
| `mqtt_message_processing_latency_seconds` | histogram | Reception → commit |
| `ingest_queue_depth`, `ingest_backpressure_total` | gauge, counter | Pipeline pressure |
| `spool_errors_total` | counter | Spool write failures |
| `websocket_clients`, `websocket_events_sent_total`, `websocket_events_dropped_total` | gauge, counters | Real-time stream |
| Node.js defaults | various | CPU, memory, event loop lag, GC |

**Suggested alerts**

| Alert | Condition | Action |
|---|---|---|
| Broker disconnected | `mqtt_connected == 0` for 5 min | Check broker, network, certificates; look for duplicate client ids |
| Database errors | `rate(db_errors_total[5m]) > 0` | Check PostgreSQL; the spool is buffering |
| Dead letters | `increase(mqtt_messages_failed_total[1h]) > 0` | Inspect `SPOOL_DIR/dead-letter/` |
| Queue saturation | `ingest_queue_depth > 0.8 × INGEST_QUEUE_MAX` | Database too slow: tune the batch size, pool and concurrency |
| No data | `increase(mqtt_messages_received_total[15m]) == 0` during operating hours | Sensor or broker problem; the dashboard shows `stale` |
| Spool growth | file count in `SPOOL_DIR` rising | Database unreachable or slow |

**Logs:** JSON lines (Pino), with `requestId` on every HTTP log line. Key messages: `Service started`, `MQTT connection established`, `MQTT subscription active`, `Transient database error; retrying`, `Message validation issues`, `Message could not be stored in PostgreSQL; written to dead-letter file`, `Ingestion queue full; pausing MQTT intake (backpressure)`. View them with `pm2 logs mqtt-postgres-server`.

**Useful SQL checks:** see README §7 (latest messages, per-device counts, problem messages, restoring binary payloads).

## 32. Testing

`npm test` runs **81 tests in 9 suites** against real components: an in-process MQTT broker (aedes) and a throw-away PostgreSQL (`embedded-postgres`) with the migrations applied. The database configured in `.env` is never touched. To use another disposable database, set `TEST_DATABASE_URL`; its name must contain `test`, and all of its tables are truncated.

| Suite | Tests | Covers |
|---|---|---|
| `telemetry.test.ts` | 25 | Parser, normalizer, processor (unit) |
| `cafeteria.test.ts` | 14 | Cafeteria CRUD, live view, glitch filtering, history buckets, entrance flow with jitter and resets, auth/register/login |
| `api.test.ts` | 12 | Health, roles, pagination, filters, validation errors, devices, statistics, subscriptions, CORS, OpenAPI, rate limiting |
| `message.test.ts` | 11 | JSON/text/binary/malformed/nested payloads, multiple devices, duplicates, last-seen, QoS 0/2, retained, manual approval |
| `reliability.test.ts` | 6 | Database outage (TCP cut through a proxy), crash + spool replay, idempotent replay, database ack mode, telemetry-failure fallback, dead-letter, backpressure |
| `mqtt.test.ts` | 5 | Connect, unreachable broker, auth failure and recovery, reconnect with exactly-once resubscription, duplicate connection guard |
| `websocket.test.ts` | 4 | Auth, delivery after commit, device/topic filtering, authorization filtering |
| `bms.test.ts` | 3 | BMS extractor shapes |
| `shutdown.test.ts` | 1 | Graceful drain releases the spool |

**Test strategy:** pure processors are unit-tested; everything that involves I/O is tested end to end through the public interfaces (MQTT in, SQL/REST/WebSocket out). Failure modes are injected with real mechanisms (a TCP proxy for outages, real constraint violations), not mocks.

**When adding features:** add a test to the matching suite. For analytics changes, include sensor quirks (duplicate timestamps, counter resets, out-of-range queues) in the fixtures.

---

# Appendices

## A. Glossary

| Term | Meaning |
|---|---|
| BMS | Building Management System. Here: cafeteria occupancy, queue and entrance sensing |
| Broker | MQTT server that routes messages between publishers and subscribers (AWS IoT Core in production) |
| QoS | MQTT Quality of Service: 0 at most once, 1 at least once, 2 exactly once (broker ↔ client only) |
| Persistent session | `cleanSession=false`: the broker keeps subscriptions and queues QoS ≥ 1 messages while the client is offline |
| PUBACK / PUBREC | Broker acknowledgements for QoS 1 / QoS 2 |
| Spool | Local append-only file log of received messages, used as a write-ahead log |
| Dead letter | A message that PostgreSQL rejected permanently, written to `SPOOL_DIR/dead-letter/` |
| Backpressure | Slowing intake (withholding acks) when downstream cannot keep up |
| Envelope | A received message with metadata, before processing |
| Normalization | Mapping device-specific fields to the common telemetry columns |
| Counter | A food-service counter with a queue length (`…Q`) and status text (`…T`) |
| Cumulative counter | A sensor value that only grows (apart from resets); flows are its increases |
| Bucket | A fixed time interval used to aggregate history |
| Stale | No sensor data within `DEVICE_OFFLINE_AFTER_SECONDS` |
| UUIDv7 | Time-ordered UUID |
| JWT | JSON Web Token used as the API bearer token |

## B. Error code catalogue

| HTTP | Code | Raised by |
|---|---|---|
| 400 | `VALIDATION_ERROR` | Any request failing schema validation; `startDate` after `endDate` |
| 400 | `INVALID_RANGE` | Cafeteria history: start ≥ end, > 92 days, > 10,000 buckets |
| 400 | `INVALID_TOPIC` | Add subscription with an invalid filter |
| 400 | `FST_ERR_*` / `BAD_REQUEST` | Malformed JSON body, wrong content type |
| 401 | `UNAUTHORIZED` | Missing, invalid or expired token; bad claims |
| 401 | `INVALID_CREDENTIALS` | Login failed |
| 403 | `FORBIDDEN` | Role insufficient; metrics role on WebSocket |
| 403 | `REGISTRATION_DISABLED` | Register with `AUTH_REGISTRATION_ENABLED=false` |
| 403 | `TOPIC_NOT_ALLOWED` | `$` topic or outside the allowed prefixes |
| 404 | `NOT_FOUND` | Unknown resource or route; device hidden from a viewer |
| 409 | `ALREADY_EXISTS` | Duplicate device, cafeteria name or email |
| 409 | `ALREADY_SUBSCRIBED` | Topic already in `MQTT_TOPICS` |
| 409 | `STATIC_SUBSCRIPTION` | Removing an env topic at runtime |
| 413 | `FST_ERR_CTP_BODY_TOO_LARGE` | Body over 64 KB |
| 429 | `RATE_LIMITED` | Rate limit exceeded |
| 500 | `INTERNAL_ERROR` | Unexpected error (details only in the logs, find them by `requestId`) |
| 503 | `TOO_MANY_CLIENTS` | WebSocket client limit |
| 503 | — | `/api/health/ready` when not ready |

## C. Processing status reference

| Status | Meaning | Telemetry / BMS rows |
|---|---|---|
| `processed` | JSON parsed and normalized cleanly | yes |
| `processed_with_warnings` | Stored and normalized, but some values were rejected or there was a device-id mismatch; see `processing_error` | yes (valid values) |
| `raw_only` | Text, binary or empty payload | no |
| `invalid_payload` | Looked like JSON but was malformed | no |
| `unauthorized_device` | Device known but not authorized | no |
| `unknown_device` | Device not registered (strict mode) | no |
| `failed` | Derived data could not be stored; original message kept | no |

## D. Requirements traceability

| Requirement(s) | Implementation | Verified by |
|---|---|---|
| FR-MQ-01…03, 07 | `mqtt/mqtt.connection.ts`, `config/mqtt.config.ts`, `services/subscription.service.ts` | `mqtt.test.ts` |
| FR-MQ-04, 05 | `services/subscription.service.ts`, `routes/mqtt.routes.ts` | `api.test.ts` |
| FR-IN-01, 02 | `mqtt/mqtt.message-handler.ts` | `message.test.ts`, `reliability.test.ts` |
| FR-IN-03 | `ingest/spool.ts`, `IngestionService.replaySpool` | `reliability.test.ts`, `shutdown.test.ts` |
| FR-IN-04…06 | `services/ingestion.service.ts`, `utils/retry.ts` | `reliability.test.ts` |
| FR-IN-07 | `message.processor.ts` (dedup key), `message.repository.ts` (`skipDuplicates`) | `message.test.ts` |
| FR-IN-08 | `ingest/bounded-queue.ts`, `IngestionService.enqueue` | `reliability.test.ts` |
| FR-PR-01…06 | `processors/*` | `telemetry.test.ts`, `message.test.ts` |
| FR-BMS-01…04 | `processors/bms.extractor.ts`, `repositories/bms.repository.ts` | `bms.test.ts`, `cafeteria.test.ts` |
| FR-DV-01…06 | `services/device.service.ts`, `repositories/device.repository.ts`, `routes/device.routes.ts` | `message.test.ts`, `api.test.ts` |
| FR-CF-01…07 | `services/cafeteria.service.ts`, `repositories/cafeteria.repository.ts`, `routes/cafeteria.routes.ts` | `cafeteria.test.ts` |
| FR-AU-01…05 | `services/auth.service.ts`, `routes/auth.routes.ts`, `middleware/auth.middleware.ts`, `scripts/` | `cafeteria.test.ts`, `api.test.ts` |
| FR-AP-01…03 | `routes/mqtt.routes.ts`, `routes/device.routes.ts`, `services/statistics.service.ts` | `api.test.ts` |
| FR-WS-01, 02 | `websocket/websocket.server.ts` | `websocket.test.ts` |
| FR-OB-01, 02 | `routes/health.routes.ts`, `metrics/metrics.ts`, `utils/logger.ts` | `api.test.ts` |

## E. Known limitations and recommendations

| # | Limitation | Impact | Recommendation |
|---|---|---|---|
| 1 | No data retention or partitioning | `mqtt_messages` and the BMS tables grow without limit (roughly one message per second per sensor) | Add a retention job (delete by `received_at`; children cascade), or monthly partitioning / TimescaleDB |
| 2 | `count(*)` pagination and statistics scans | Slow on tens of millions of rows | Keyset pagination; estimated counts |
| 3 | Cafeteria sensor sends no message id | QoS 1 redeliveries are stored twice | Ask the firmware to add `messageId`; analytics already tolerate duplicates |
| 4 | Single instance per client id | No horizontal scaling of ingestion | MQTT 5 shared subscriptions or an external queue ([§18](#18-extension-points)) |
| 5 | Stateless JWT | Individual tokens cannot be revoked; role changes apply at the next login | Short `AUTH_TOKEN_TTL`; a token-version column or identity provider if needed |
| 6 | Self-registration enabled by default | Anyone who can reach the API can create a viewer account | Set `AUTH_REGISTRATION_ENABLED=false` in production unless open sign-up is intended |
| 7 | No password reset / user admin API | Users are managed with the CLI | Add admin user endpoints if needed |
| 8 | Offline detection by a 1-minute sweep | Up to `DEVICE_OFFLINE_AFTER_SECONDS` + 60 s delay | MQTT Last Will on a status topic |
| 9 | Spool without fsync | OS crash or power loss can lose the last few milliseconds | `SPOOL_FSYNC=true` if required |
| 10 | History omits empty buckets | Clients must fill gaps | Documented; optional `generate_series` fill server-side |
| 11 | README test count (64) is out of date | Documentation drift | The current count is 81; update the README |
| 12 | `npm audit` advisory in `effect` (transitive dependency of the Prisma CLI) | Dev/migration-time only | Upgrade Prisma when a fix is released |

## F. Developer onboarding checklist

1. Read Part II §7–§10 (context, structure, message lifecycle).
2. Install Node 22.12+ and PostgreSQL (UTF8). Copy `.env.example` to `.env`.
3. Run `npm install`, `npx prisma migrate dev`, `npm test` (all tests should pass), then `npm run dev`.
4. Create an admin: `npm run user:create -- --email you@example.com --name "You" --role admin`.
5. Open `http://localhost:3000/docs`, log in through `/api/auth/login`, and try the cafeteria endpoints.
6. Publish a test message (README §7) and watch it arrive in `mqtt_messages` and on the WebSocket.
7. Before changing analytics code, read [§12.3](#123-entrance-flow-algorithm). Before changing ingestion code, read [§15](#15-reliability-design).
8. After a change: run `npm run typecheck` and `npm test`; for production, run `npm run build` and `pm2 restart mqtt-postgres-server`.
