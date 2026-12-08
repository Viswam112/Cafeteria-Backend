import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';

/**
 * Prometheus metrics plus plain counters used by the statistics endpoint.
 * Labels are deliberately low-cardinality (no topic or device labels).
 */
export class Metrics {
  readonly registry = new Registry();

  readonly messagesReceived = new Counter({
    name: 'mqtt_messages_received_total',
    help: 'MQTT messages received from the broker',
    labelNames: ['qos'] as const,
    registers: [this.registry],
  });
  readonly messagesPersisted = new Counter({
    name: 'mqtt_messages_persisted_total',
    help: 'MQTT messages committed to PostgreSQL',
    labelNames: ['status'] as const,
    registers: [this.registry],
  });
  readonly messagesDuplicate = new Counter({
    name: 'mqtt_messages_duplicate_total',
    help: 'Messages skipped because they were already stored (dedup key or replayed id)',
    registers: [this.registry],
  });
  readonly messagesFailed = new Counter({
    name: 'mqtt_messages_failed_total',
    help: 'Messages that could not be stored in PostgreSQL and were written to the dead-letter file',
    registers: [this.registry],
  });
  readonly validationFailures = new Counter({
    name: 'mqtt_message_validation_failures_total',
    help: 'Messages with invalid payloads or telemetry warnings',
    labelNames: ['kind'] as const,
    registers: [this.registry],
  });
  readonly mqttReconnects = new Counter({
    name: 'mqtt_reconnects_total',
    help: 'MQTT reconnection attempts',
    registers: [this.registry],
  });
  readonly mqttConnected = new Gauge({
    name: 'mqtt_connected',
    help: '1 when connected to the MQTT broker',
    registers: [this.registry],
  });
  readonly dbErrors = new Counter({
    name: 'db_errors_total',
    help: 'Database errors during ingestion',
    labelNames: ['kind'] as const,
    registers: [this.registry],
  });
  readonly processingLatency = new Histogram({
    name: 'mqtt_message_processing_latency_seconds',
    help: 'Time from MQTT reception to PostgreSQL commit',
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60],
    registers: [this.registry],
  });
  readonly queueDepth = new Gauge({
    name: 'ingest_queue_depth',
    help: 'Messages waiting in the in-memory ingestion queue',
    registers: [this.registry],
  });
  readonly backpressureEvents = new Counter({
    name: 'ingest_backpressure_total',
    help: 'Times MQTT intake paused because the ingestion queue was full',
    registers: [this.registry],
  });
  readonly spoolErrors = new Counter({
    name: 'spool_errors_total',
    help: 'Errors writing to the local durable spool',
    registers: [this.registry],
  });
  readonly wsClients = new Gauge({
    name: 'websocket_clients',
    help: 'Connected WebSocket clients',
    registers: [this.registry],
  });
  readonly wsEventsSent = new Counter({
    name: 'websocket_events_sent_total',
    help: 'Events delivered to WebSocket clients',
    registers: [this.registry],
  });
  readonly wsEventsDropped = new Counter({
    name: 'websocket_events_dropped_total',
    help: 'Events not delivered because a WebSocket client was too slow',
    registers: [this.registry],
  });

  /** Counters since process start, exposed by /api/mqtt/statistics. */
  readonly runtime = {
    received: 0,
    persisted: 0,
    duplicates: 0,
    deadLettered: 0,
    dbErrors: 0,
    reconnects: 0,
    lastReceivedAt: null as Date | null,
    lastPersistedAt: null as Date | null,
  };

  constructor(opts: { collectDefaults?: boolean } = {}) {
    if (opts.collectDefaults ?? true) collectDefaultMetrics({ register: this.registry });
  }
}
