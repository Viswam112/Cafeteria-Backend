import type { IPublishPacket } from 'mqtt';
import type { Logger } from '../utils/logger.js';
import type { Metrics } from '../metrics/metrics.js';
import type { DurableSpool, SpoolRef } from '../ingest/spool.js';
import type { IngestionService } from '../services/ingestion.service.js';
import type { InboundMessageSink } from './mqtt.client.js';
import type { MessageEnvelope, QoS } from './mqtt.types.js';
import { uuidv7 } from '../utils/ids.js';

export type AckMode = 'spool' | 'database';

/**
 * Centralized entry point for every inbound MQTT message.
 *
 * Work done here is deliberately minimal and non-blocking: capture topic/payload/metadata,
 * assign an id, append to the durable spool, hand off to the bounded ingestion queue.
 * Parsing, validation and database writes happen asynchronously in the ingestion workers.
 *
 * The broker acknowledgement (PUBACK / PUBREC) is released only after the message is durably
 * accepted: written to the spool (ack mode "spool") or committed to PostgreSQL (ack mode
 * "database", or when the spool is unwritable). While the queue is full the acknowledgement is
 * withheld, which also stops mqtt.js reading from the socket (backpressure to the broker).
 */
export class MqttMessageHandler implements InboundMessageSink {
  /** QoS 2 packet ids accepted but not yet released (PUBREL) — guards against DUP redelivery. */
  private readonly qos2InFlight = new Set<number>();

  constructor(
    private readonly spool: DurableSpool,
    private readonly ingestion: IngestionService,
    private readonly metrics: Metrics,
    private readonly logger: Logger,
    private readonly ackMode: AckMode,
    private readonly logPayloads = false,
  ) {}

  onMessage(packet: IPublishPacket, done: (err?: Error) => void): void {
    this.accept(packet).then(
      () => done(),
      (err: Error) => {
        this.logger.error({ err, topic: packet.topic }, 'MQTT message not accepted; it will not be acknowledged');
        done(err);
      },
    );
  }

  onQos2Publish(packet: IPublishPacket, done: (err: Error | null, reasonCode?: number) => void): void {
    const pid = packet.messageId;
    if (pid !== undefined && packet.dup && this.qos2InFlight.has(pid)) {
      this.logger.debug({ topic: packet.topic, messageId: pid }, 'Duplicate QoS 2 delivery ignored');
      done(null, 0);
      return;
    }
    this.accept(packet).then(
      () => {
        if (pid !== undefined) this.qos2InFlight.add(pid);
        done(null, 0);
      },
      (err: Error) => {
        this.logger.error({ err, topic: packet.topic }, 'MQTT QoS 2 message not accepted; it will not be acknowledged');
        done(err);
      },
    );
  }

  onQos2Release(packet: IPublishPacket, done: (err?: Error) => void): void {
    if (packet.messageId !== undefined) this.qos2InFlight.delete(packet.messageId);
    done();
  }

  /** Call when a new (non-resumed) session starts: in-flight QoS 2 state is no longer valid. */
  resetSession(): void {
    this.qos2InFlight.clear();
  }

  private async accept(packet: IPublishPacket): Promise<void> {
    const receivedAt = new Date();
    const payload = Buffer.isBuffer(packet.payload) ? packet.payload : Buffer.from(packet.payload ?? '');
    const envelope: MessageEnvelope = {
      id: uuidv7(receivedAt.getTime()),
      topic: packet.topic,
      payload,
      qos: (packet.qos ?? 0) as QoS,
      retain: packet.retain === true,
      dup: packet.dup === true,
      receivedAt,
    };
    this.metrics.messagesReceived.inc({ qos: String(envelope.qos) });
    this.metrics.runtime.received++;
    this.metrics.runtime.lastReceivedAt = receivedAt;
    this.logger.debug(
      {
        id: envelope.id,
        topic: envelope.topic,
        qos: envelope.qos,
        retain: envelope.retain,
        bytes: payload.length,
        ...(this.logPayloads ? { payload: payload.toString('utf8').slice(0, 1_000) } : {}),
      },
      'Incoming MQTT message',
    );

    let spoolRef: SpoolRef | null = null;
    try {
      spoolRef = this.spool.append(envelope);
    } catch (err) {
      this.metrics.spoolErrors.inc();
      this.logger.error({ err, id: envelope.id }, 'Spool write failed; acknowledging this message only after the database commit');
    }

    if (this.ackMode === 'spool' && spoolRef) {
      await this.ingestion.enqueue({ envelope, spoolRef });
      return;
    }

    await new Promise<void>((resolve, reject) => {
      this.ingestion
        .enqueue({
          envelope,
          spoolRef,
          onSettled: () => resolve(),
          onAborted: (err) => reject(err),
        })
        .catch(reject);
    });
  }
}
