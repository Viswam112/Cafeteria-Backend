import type { FastifyInstance } from 'fastify';
import type { Env } from './config/env.js';
import { createDatabase, type DatabaseHandle } from './config/database.js';
import { buildMqttConfig, parseTopicList } from './config/mqtt.config.js';
import type { Logger } from './utils/logger.js';
import { Metrics } from './metrics/metrics.js';
import { MqttConnectionManager } from './mqtt/mqtt.connection.js';
import { MqttMessageHandler } from './mqtt/mqtt.message-handler.js';
import type { MqttClientFactory } from './mqtt/mqtt.client.js';
import { BoundedQueue } from './ingest/bounded-queue.js';
import { DurableSpool } from './ingest/spool.js';
import { MessageProcessor } from './processors/message.processor.js';
import { MessageRepository } from './repositories/message.repository.js';
import { DeviceRepository } from './repositories/device.repository.js';
import { TelemetryRepository } from './repositories/telemetry.repository.js';
import { BmsRepository } from './repositories/bms.repository.js';
import { CafeteriaRepository } from './repositories/cafeteria.repository.js';
import { CafeteriaService } from './services/cafeteria.service.js';
import { AuthService } from './services/auth.service.js';
import { DeviceService } from './services/device.service.js';
import { TelemetryService } from './services/telemetry.service.js';
import { MessageService } from './services/message.service.js';
import { IngestionService, type QueueItem } from './services/ingestion.service.js';
import { TopicSubscriptionService } from './services/subscription.service.js';
import { StatisticsService } from './services/statistics.service.js';
import { WebSocketHub } from './websocket/websocket.server.js';
import { buildHttpApp, type AppServices } from './app.js';
import { describeError, retry } from './utils/retry.js';

/** The database is reachable but configured in a way that would corrupt or reject data. */
export class DatabaseSettingsError extends Error {
  override name = 'DatabaseSettingsError';
}

async function verifyDatabaseSettings(database: DatabaseHandle): Promise<void> {
  const { timeZone, encoding } = await database.serverSettings();
  if (timeZone !== 'UTC' && timeZone !== 'Etc/UTC') {
    // Happens when a connection pooler (e.g. PgBouncer) drops the startup "options" parameter.
    throw new DatabaseSettingsError(
      `PostgreSQL session time zone is "${timeZone}" but must be UTC for correct timestamps. ` +
        'A connection pooler probably dropped the startup "options" parameter; set the default on the database role instead: ' +
        `ALTER ROLE <user> SET timezone = 'UTC';`,
    );
  }
  if (encoding.toUpperCase() !== 'UTF8') {
    throw new DatabaseSettingsError(
      `PostgreSQL database encoding is "${encoding}" but must be UTF8, otherwise device payloads with non-ASCII text cannot be stored. ` +
        `Create the database with: CREATE DATABASE mqtt_database ENCODING 'UTF8' TEMPLATE template0;`,
    );
  }
}

export interface ApplicationOptions {
  /** Called for unrecoverable runtime conditions detected after start (default: log fatal). */
  onFatal?: (err: Error) => void;
  mqttClientFactory?: MqttClientFactory;
  /** Collect Node.js process metrics (disable in tests that create several applications). */
  collectDefaultMetrics?: boolean;
}

export interface Application {
  http: FastifyInstance;
  services: AppServices;
  spool: DurableSpool;
  start(): Promise<void>;
  stop(): Promise<void>;
}

/**
 * Composition root: wires configuration, database, MQTT, ingestion pipeline, HTTP and
 * WebSocket. The MQTT consumer and HTTP server are independent; either can be unavailable
 * without crashing the other.
 */
export async function createApplication(env: Env, logger: Logger, opts: ApplicationOptions = {}): Promise<Application> {
  const metrics = new Metrics({ collectDefaults: opts.collectDefaultMetrics ?? true });
  const mqttConfig = buildMqttConfig(env);
  for (const w of mqttConfig.warnings) logger.warn(w);
  const staticTopics = parseTopicList(env.MQTT_TOPICS, env.MQTT_QOS);

  const database: DatabaseHandle = createDatabase(env, logger);
  const prisma = database.prisma;

  const messageRepo = new MessageRepository(prisma);
  const deviceRepo = new DeviceRepository(prisma);
  const telemetryRepo = new TelemetryRepository(prisma);
  const bmsRepo = new BmsRepository();
  const devices = new DeviceService(deviceRepo, env.DEVICE_REGISTRATION_MODE, env.DEVICE_OFFLINE_AFTER_SECONDS, logger);
  const telemetry = new TelemetryService(telemetryRepo);
  const messages = new MessageService(messageRepo);

  const mqtt = new MqttConnectionManager(mqttConfig, logger, metrics, opts.mqttClientFactory);
  const subscriptions = new TopicSubscriptionService(prisma, mqtt, staticTopics, env.MQTT_SUBSCRIPTION_ALLOWED_PREFIXES, logger);

  const processor = new MessageProcessor({
    deviceIdTopicPatterns: env.DEVICE_ID_TOPIC_PATTERNS,
    deviceIdTopicMap: env.DEVICE_ID_TOPIC_MAP,
    deviceIdPayloadFields: env.DEVICE_ID_PAYLOAD_FIELDS,
    deviceIdRegex: env.DEVICE_ID_REGEX,
    messageIdFields: env.MESSAGE_ID_FIELDS,
    maxPayloadBytes: env.MAX_PAYLOAD_BYTES,
    maxReadingsPerMessage: env.MAX_READINGS_PER_MESSAGE,
    maxClockSkewSeconds: env.MAX_CLOCK_SKEW_SECONDS,
    getSubscriptionFilters: () => subscriptions.filters(),
  });

  const spool = new DurableSpool({ dir: env.SPOOL_DIR, fsync: env.SPOOL_FSYNC, segmentMaxEntries: env.SPOOL_SEGMENT_MAX_ENTRIES }, logger);
  const queue = new BoundedQueue<QueueItem>(env.INGEST_QUEUE_MAX);
  const ingestion = new IngestionService(
    { prisma, queue, spool, processor, devices, telemetry, messageRepo, telemetryRepo, bmsRepo, deviceRepo, metrics, logger },
    {
      concurrency: env.INGEST_CONCURRENCY,
      batchSize: env.INGEST_BATCH_SIZE,
      batchWaitMs: env.INGEST_BATCH_WAIT_MS,
      retryBaseMs: env.INGEST_RETRY_BASE_MS,
      retryMaxMs: env.INGEST_RETRY_MAX_MS,
      transactionTimeoutMs: Math.max(env.DB_STATEMENT_TIMEOUT_MS, 30_000),
      transactionMaxWaitMs: env.DB_POOL_CONNECTION_TIMEOUT_MS,
    },
  );
  const handler = new MqttMessageHandler(spool, ingestion, metrics, logger, env.MQTT_ACK_MODE, env.LOG_PAYLOADS);
  mqtt.on('connected', (connack) => {
    if (!connack.sessionPresent) handler.resetSession();
  });

  const cafeterias = new CafeteriaService(new CafeteriaRepository(prisma), env.STATS_TIMEZONE, env.DEVICE_OFFLINE_AFTER_SECONDS, env.MAX_VALID_QUEUE);
  const auth = new AuthService(prisma);
  const statistics = new StatisticsService(messageRepo, devices, mqtt, ingestion, metrics, env.STATS_TIMEZONE);
  const wsHub = new WebSocketHub(ingestion, metrics, logger, {
    maxClients: env.WS_MAX_CLIENTS,
    heartbeatMs: env.WS_HEARTBEAT_MS,
    maxSubscriptions: env.WS_MAX_SUBSCRIPTIONS,
    maxBufferedBytes: env.WS_MAX_BUFFERED_BYTES,
  });

  let ready = false;
  let stopping: Promise<void> | null = null;
  const lifecycle = new AbortController();

  const services: AppServices = {
    database,
    mqtt,
    ingestion,
    subscriptions,
    messages,
    devices,
    telemetry,
    statistics,
    cafeterias,
    auth,
    metrics,
    wsHub,
    isReady: () => ready,
  };
  const http = await buildHttpApp(env, logger, services);

  return {
    http,
    services,
    spool,
    async start() {
      logger.info(
        { env: env.NODE_ENV, ackMode: env.MQTT_ACK_MODE, deviceRegistration: env.DEVICE_REGISTRATION_MODE, topics: staticTopics.map((t) => t.topic) },
        'Starting MQTT to PostgreSQL service',
      );
      if (await database.ping(5_000)) {
        await verifyDatabaseSettings(database);
      } else {
        logger.warn('PostgreSQL is not reachable at startup; messages will be spooled and retried until it is available');
        // Verify the settings as soon as the database becomes reachable.
        void retry(() => verifyDatabaseSettings(database), {
          baseMs: 1_000,
          maxMs: 30_000,
          isRetryable: (err) => !(err instanceof DatabaseSettingsError),
          signal: lifecycle.signal,
        }).catch((err) => {
          if (err instanceof DatabaseSettingsError) opts.onFatal?.(err) ?? logger.fatal({ err }, err.message);
        });
      }
      // 1. Durable spool first: replays anything left over from a previous run.
      spool.open();
      // 2. Workers start draining (and retrying while the database is down).
      ingestion.start();
      devices.startOfflineSweeper();
      // 3. HTTP API.
      await http.listen({ host: env.HOST, port: env.PORT });
      // 4. MQTT: subscriptions are applied on every (re)connect.
      mqtt.start(handler);
      void subscriptions.loadFromDatabase(lifecycle.signal).catch((err) => {
        if (!lifecycle.signal.aborted) logger.error({ err: describeError(err) }, 'Failed to load runtime subscriptions');
      });
      ready = true;
      logger.info({ address: http.server.address() }, 'Service started');
    },
    stop() {
      stopping ??= (async () => {
        ready = false;
        logger.info('Shutting down gracefully');
        lifecycle.abort();
        devices.stopOfflineSweeper();
        // Stop receiving first (the broker keeps queueing for our persistent session) ...
        await mqtt.stop().catch((err) => logger.error({ err }, 'Error closing MQTT connection'));
        // ... then drain what was already accepted into PostgreSQL.
        await ingestion.stop(env.SHUTDOWN_TIMEOUT_MS);
        spool.close();
        wsHub.close();
        await http.close().catch((err) => logger.error({ err }, 'Error closing HTTP server'));
        await database.close();
        logger.info('Shutdown complete');
      })();
      return stopping;
    },
  };
}
