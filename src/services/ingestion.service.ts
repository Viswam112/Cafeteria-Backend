import { EventEmitter } from 'node:events';
import type { PrismaClient } from '../generated/prisma/client.js';
import type { Logger } from '../utils/logger.js';
import type { Metrics } from '../metrics/metrics.js';
import type { MessageEnvelope } from '../mqtt/mqtt.types.js';
import type { IngestQueue } from '../ingest/bounded-queue.js';
import type { DurableSpool, SpoolRef } from '../ingest/spool.js';
import type { MessageProcessor, PreparedMessage } from '../processors/message.processor.js';
import type { MessageRepository } from '../repositories/message.repository.js';
import type { TelemetryRepository } from '../repositories/telemetry.repository.js';
import { toBmsRows, type BmsRepository } from '../repositories/bms.repository.js';
import type { DeviceRepository, LastSeenUpdate } from '../repositories/device.repository.js';
import type { DeviceAccess, DeviceService } from './device.service.js';
import type { TelemetryService } from './telemetry.service.js';
import { AbortedError, describeError, isTransientDbError, retry } from '../utils/retry.js';

export type IngestOutcome = 'persisted' | 'duplicate' | 'dead_lettered';

export interface QueueItem {
  envelope: MessageEnvelope;
  spoolRef: SpoolRef | null;
  /** Called once the message is durably handled (database ack mode waits for this). */
  onSettled?: (outcome: IngestOutcome) => void;
  /** Called if the pipeline stops before the message was handled (it stays in the spool). */
  onAborted?: (err: Error) => void;
}

/** Emitted only after PostgreSQL confirmed the commit. */
export interface PersistedMessageEvent {
  messageId: string;
  topic: string;
  deviceId: string | null;
  messageType: string | null;
  receivedAt: string;
  deviceTimestamp: string | null;
  processingStatus: string;
  deviceAuthorized: boolean;
  payload: unknown;
  telemetry: Array<{
    temperature: number | null;
    humidity: number | null;
    latitude: number | null;
    longitude: number | null;
    speed: number | null;
    batteryLevel: number | null;
    recordedAt: string | null;
    additionalData: Record<string, unknown>;
  }>;
}

export interface IngestionOptions {
  concurrency: number;
  batchSize: number;
  batchWaitMs: number;
  retryBaseMs: number;
  retryMaxMs: number;
  transactionTimeoutMs: number;
  transactionMaxWaitMs: number;
}

export interface IngestionDeps {
  prisma: PrismaClient;
  queue: IngestQueue<QueueItem>;
  spool: DurableSpool;
  processor: MessageProcessor;
  devices: DeviceService;
  telemetry: TelemetryService;
  messageRepo: MessageRepository;
  telemetryRepo: TelemetryRepository;
  /** Structured cafeteria BMS tables (counter status, occupancy, entrance counts). */
  bmsRepo?: BmsRepository;
  deviceRepo: DeviceRepository;
  metrics: Metrics;
  logger: Logger;
}

/**
 * Asynchronous ingestion pipeline: bounded queue -> N workers -> batched transactional writes.
 *
 * Guarantees:
 *  - a message is reported as persisted only after PostgreSQL commits it;
 *  - transient database errors (outage, pool exhaustion, deadlock) are retried with
 *    exponential backoff indefinitely; nothing is discarded while PostgreSQL is down;
 *  - a non-transient failure of a batch falls back to per-message inserts; if storing the
 *    normalized telemetry fails, the original message is still stored (status "failed");
 *    if even that fails, the message is written to the dead-letter file;
 *  - spool entries are released only after one of the above outcomes.
 */
export class IngestionService extends EventEmitter<{ persisted: [PersistedMessageEvent] }> {
  private workers: Promise<void>[] = [];
  private replayTask: Promise<void> | null = null;
  private readonly abort = new AbortController();
  private started = false;
  private backpressureLoggedAt = 0;

  constructor(
    private readonly deps: IngestionDeps,
    private readonly opts: IngestionOptions,
  ) {
    super();
  }

  get queueDepth(): number {
    return this.deps.queue.size;
  }

  start(): void {
    if (this.started) return;
    this.started = true;
    for (let i = 0; i < this.opts.concurrency; i++) this.workers.push(this.workerLoop(i));
    this.replayTask = this.replaySpool();
    this.deps.logger.info({ concurrency: this.opts.concurrency, batchSize: this.opts.batchSize }, 'Ingestion pipeline started');
  }

  /**
   * Adds a message to the queue. When the queue is full this waits for space, which pauses
   * MQTT intake (backpressure) instead of growing memory without bound.
   */
  async enqueue(item: QueueItem): Promise<void> {
    const { queue, metrics } = this.deps;
    while (!queue.offer(item)) {
      metrics.backpressureEvents.inc();
      const now = Date.now();
      if (now - this.backpressureLoggedAt > 10_000) {
        this.backpressureLoggedAt = now;
        this.deps.logger.warn({ queueDepth: queue.size, capacity: queue.capacity }, 'Ingestion queue full; pausing MQTT intake (backpressure)');
      }
      await queue.waitForSpace();
      if (queue.closed) throw new Error('ingestion queue is closed');
    }
    metrics.queueDepth.set(queue.size);
  }

  /** Drains the queue. Messages still pending after timeoutMs remain in the spool for replay. */
  async stop(timeoutMs: number): Promise<void> {
    if (!this.started) return;
    this.deps.queue.close();
    const all = Promise.all([...this.workers, this.replayTask]);
    let timer: NodeJS.Timeout | undefined;
    const timedOut = await Promise.race([
      all.then(() => false),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(() => resolve(true), timeoutMs);
      }),
    ]);
    if (timer) clearTimeout(timer);
    if (timedOut) {
      this.deps.logger.warn(
        { queueDepth: this.deps.queue.size },
        'Ingestion drain timed out; aborting retries. Unfinished messages remain in the spool and will be replayed on next start',
      );
      this.abort.abort();
      await all;
    }
    this.deps.metrics.queueDepth.set(this.deps.queue.size);
    this.deps.logger.info('Ingestion pipeline stopped');
  }

  // ------------------------------------------------------------------------------------------

  private async replaySpool(): Promise<void> {
    try {
      for await (const { envelope, ref } of this.deps.spool.replay()) {
        if (this.deps.queue.closed) break;
        await this.enqueue({ envelope, spoolRef: ref });
      }
    } catch (err) {
      if (!this.deps.queue.closed) this.deps.logger.error({ err }, 'Spool replay failed');
    }
  }

  private async workerLoop(index: number): Promise<void> {
    const { queue, logger, metrics } = this.deps;
    for (;;) {
      const batch = await queue.take(this.opts.batchSize, this.opts.batchWaitMs);
      if (batch.length === 0) return; // closed and drained
      metrics.queueDepth.set(queue.size);
      try {
        await this.processBatch(batch);
      } catch (err) {
        if (err instanceof AbortedError) {
          for (const item of batch) item.onAborted?.(err);
          // Drain the rest of the queue as aborted too: they remain in the spool.
          for (let rest = await queue.take(Number.MAX_SAFE_INTEGER, 0); rest.length; rest = await queue.take(Number.MAX_SAFE_INTEGER, 0)) {
            for (const item of rest) item.onAborted?.(err);
          }
          return;
        }
        // processBatch handles its own failures; reaching this is a bug. Never lose the batch silently.
        logger.error({ err, worker: index, batch: batch.length }, 'Unexpected ingestion error; dead-lettering batch');
        for (const item of batch) this.deadLetter(item, describeError(err), 0);
      }
    }
  }

  private retryDb<T>(fn: (attempt: number) => Promise<T>, what: string) {
    return retry(fn, {
      baseMs: this.opts.retryBaseMs,
      maxMs: this.opts.retryMaxMs,
      isRetryable: isTransientDbError,
      signal: this.abort.signal,
      onRetry: (err, attempt, delayMs) => {
        this.deps.metrics.dbErrors.inc({ kind: 'transient' });
        this.deps.metrics.runtime.dbErrors++;
        const log = attempt === 1 || attempt % 10 === 0 ? this.deps.logger.warn : this.deps.logger.debug;
        log.call(this.deps.logger, { err: describeError(err), attempt, delayMs, operation: what }, 'Transient database error; retrying');
      },
    });
  }

  private safePrepare(envelope: MessageEnvelope): PreparedMessage {
    try {
      return this.deps.processor.prepare(envelope);
    } catch (err) {
      // Defensive: the processor is designed not to throw. Keep the raw message regardless.
      this.deps.logger.error({ err, id: envelope.id, topic: envelope.topic }, 'Message processing crashed; storing raw payload');
      return {
        envelope,
        deviceId: null,
        payloadForStorage: null,
        rawPayload: envelope.payload.toString('base64'),
        rawEncoding: 'base64',
        payloadFormat: 'binary',
        payloadSize: envelope.payload.length,
        messageType: null,
        deviceTimestamp: null,
        deviceStatus: null,
        dedupKey: null,
        readings: [],
        status: 'failed',
        issues: [`processing error: ${describeError(err)}`],
      };
    }
  }

  private async processBatch(items: QueueItem[]): Promise<void> {
    const { processor, devices, logger, metrics } = this.deps;
    const prepared = items.map((i) => this.safePrepare(i.envelope));

    const deviceIds = [...new Set(prepared.map((p) => p.deviceId).filter((d): d is string => !!d))];
    let access = new Map<string, DeviceAccess>();
    if (deviceIds.length) {
      try {
        access = (await this.retryDb(() => devices.resolveForIngestion(deviceIds), 'resolve devices')).value;
      } catch (err) {
        if (err instanceof AbortedError) throw err;
        metrics.dbErrors.inc({ kind: 'permanent' });
        logger.error({ err: describeError(err) }, 'Device registry lookup failed; messages stored without telemetry');
        for (const id of deviceIds) access.set(id, { known: false, authorized: false });
      }
    }

    const finalized = prepared.map((p) => processor.finalize(p, p.deviceId ? (access.get(p.deviceId) ?? null) : null));
    for (const m of finalized) {
      if (m.status === 'invalid_payload') metrics.validationFailures.inc({ kind: 'invalid_payload' });
      else if (m.status === 'processed_with_warnings') metrics.validationFailures.inc({ kind: 'telemetry_warning' });
      if (m.status === 'invalid_payload' || m.status === 'processed_with_warnings') {
        logger.warn({ id: m.envelope.id, topic: m.envelope.topic, deviceId: m.deviceId, issues: m.issues.slice(0, 5) }, 'Message validation issues');
      }
    }

    try {
      const { value: inserted, attempts } = await this.retryDb((attempt) => this.persist(finalized, attempt), 'insert batch');
      this.complete(items, finalized, inserted, attempts, access);
      logger.debug({ messages: items.length, inserted: inserted.size }, 'Batch persisted');
    } catch (err) {
      if (err instanceof AbortedError) throw err;
      metrics.dbErrors.inc({ kind: 'permanent' });
      metrics.runtime.dbErrors++;
      logger.error({ err: describeError(err), messages: items.length }, 'Batch insert failed; retrying messages individually');
      for (let i = 0; i < items.length; i++) await this.persistIndividually(items[i]!, finalized[i]!, access);
    }
  }

  private async persistIndividually(item: QueueItem, m: PreparedMessage, access: Map<string, DeviceAccess>): Promise<void> {
    const { logger, metrics } = this.deps;
    try {
      const { value: inserted, attempts } = await this.retryDb((attempt) => this.persist([m], attempt), 'insert message');
      this.complete([item], [m], inserted, attempts, access);
      return;
    } catch (err) {
      if (err instanceof AbortedError) throw err;
      metrics.dbErrors.inc({ kind: 'permanent' });
      logger.error({ err: describeError(err), id: m.envelope.id, topic: m.envelope.topic }, 'Insert with telemetry failed; storing original message only');
      // Keep the original message even though normalization data could not be stored.
      const fallback: PreparedMessage = {
        ...m,
        payloadForStorage: null,
        readings: [],
        status: 'failed',
        issues: [...m.issues, `normalized data could not be stored: ${describeError(err, 500)}`],
      };
      try {
        const { value: inserted, attempts } = await this.retryDb((attempt) => this.persist([fallback], attempt), 'insert raw message');
        this.complete([item], [fallback], inserted, attempts, access);
      } catch (err2) {
        if (err2 instanceof AbortedError) throw err2;
        metrics.dbErrors.inc({ kind: 'permanent' });
        logger.error({ err: describeError(err2), id: m.envelope.id, topic: m.envelope.topic }, 'Message could not be stored in PostgreSQL; written to dead-letter file');
        this.deadLetter(item, describeError(err2), 1);
      }
    }
  }

  /** One transaction: messages + telemetry + device last-seen. Returns ids actually inserted. */
  private persist(messages: PreparedMessage[], attempts: number): Promise<Set<string>> {
    const { prisma, messageRepo, telemetryRepo, bmsRepo, deviceRepo, telemetry } = this.deps;
    return prisma.$transaction(
      async (tx) => {
        const inserted = await messageRepo.insertMany(
          tx,
          messages.map((m) => messageRepo.toCreateInput(m, attempts)),
        );
        const fresh = messages.filter((m) => inserted.has(m.envelope.id));
        await telemetryRepo.insertMany(tx, fresh.flatMap((m) => telemetry.toRows(m)));
        if (bmsRepo) await bmsRepo.insertMany(tx, toBmsRows(fresh));

        const latest = new Map<string, LastSeenUpdate>();
        for (const m of fresh) {
          if (!m.deviceId || m.status === 'unknown_device') continue;
          const prev = latest.get(m.deviceId);
          if (!prev || prev.seenAt <= m.envelope.receivedAt) {
            latest.set(m.deviceId, { deviceId: m.deviceId, seenAt: m.envelope.receivedAt, status: m.deviceStatus });
          }
        }
        await deviceRepo.touchLastSeen(tx, [...latest.values()]);
        return inserted;
      },
      { timeout: this.opts.transactionTimeoutMs, maxWait: this.opts.transactionMaxWaitMs },
    );
  }

  private complete(items: QueueItem[], messages: PreparedMessage[], inserted: Set<string>, attempts: number, access: Map<string, DeviceAccess>): void {
    const { spool, metrics } = this.deps;
    const now = Date.now();
    for (let i = 0; i < items.length; i++) {
      const item = items[i]!;
      const m = messages[i]!;
      const isNew = inserted.has(m.envelope.id);
      spool.complete(item.spoolRef);
      if (isNew) {
        metrics.messagesPersisted.inc({ status: m.status });
        metrics.processingLatency.observe((now - m.envelope.receivedAt.getTime()) / 1000);
        metrics.runtime.persisted++;
        metrics.runtime.lastPersistedAt = new Date(now);
        if (attempts > 1) this.deps.logger.info({ id: m.envelope.id, attempts }, 'Message persisted after retries');
        this.emit('persisted', toEvent(m, m.deviceId ? (access.get(m.deviceId)?.authorized ?? false) : false));
      } else {
        metrics.messagesDuplicate.inc();
        metrics.runtime.duplicates++;
        this.deps.logger.debug({ id: m.envelope.id, topic: m.envelope.topic }, 'Duplicate message skipped');
      }
      item.onSettled?.(isNew ? 'persisted' : 'duplicate');
    }
  }

  private deadLetter(item: QueueItem, error: string, attempts: number): void {
    const { spool, metrics, logger } = this.deps;
    try {
      spool.deadLetter({ envelope: item.envelope, error, attempts });
      spool.complete(item.spoolRef);
      metrics.messagesFailed.inc();
      metrics.runtime.deadLettered++;
      item.onSettled?.('dead_lettered');
    } catch (err) {
      // Could not write the dead-letter file either: leave it in the spool (replayed on restart).
      logger.fatal({ err, id: item.envelope.id }, 'Failed to write dead-letter record; message kept in spool');
      item.onAborted?.(err as Error);
    }
  }
}

function toEvent(m: PreparedMessage, deviceAuthorized: boolean): PersistedMessageEvent {
  return {
    messageId: m.envelope.id,
    topic: m.envelope.topic,
    deviceId: m.deviceId,
    messageType: m.messageType,
    receivedAt: m.envelope.receivedAt.toISOString(),
    deviceTimestamp: m.deviceTimestamp?.toISOString() ?? null,
    processingStatus: m.status,
    deviceAuthorized,
    payload: m.payloadForStorage,
    telemetry: m.readings.map((r) => ({
      temperature: r.temperature,
      humidity: r.humidity,
      latitude: r.latitude,
      longitude: r.longitude,
      speed: r.speed,
      batteryLevel: r.batteryLevel,
      recordedAt: r.recordedAt?.toISOString() ?? null,
      additionalData: r.additionalData,
    })),
  };
}
