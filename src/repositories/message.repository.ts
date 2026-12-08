import { Prisma, type PrismaClient } from '../generated/prisma/client.js';
import type { PreparedMessage } from '../processors/message.processor.js';

export type DbClient = PrismaClient | Prisma.TransactionClient;

export interface MessageQuery {
  page: number;
  limit: number;
  deviceId?: string | undefined;
  topic?: string | undefined;
  startDate?: Date | undefined;
  endDate?: Date | undefined;
  processingStatus?: string | undefined;
  includeRaw?: boolean | undefined;
}

const LIST_SELECT_WITHOUT_RAW = {
  id: true,
  topic: true,
  deviceId: true,
  payload: true,
  rawEncoding: true,
  payloadFormat: true,
  payloadSize: true,
  messageType: true,
  qos: true,
  retained: true,
  receivedAt: true,
  deviceTimestamp: true,
  processingStatus: true,
  processingError: true,
  persistAttempts: true,
  createdAt: true,
} satisfies Prisma.MqttMessageSelect;

export class MessageRepository {
  constructor(private readonly db: PrismaClient) {}

  toCreateInput(m: PreparedMessage, attempts: number): Prisma.MqttMessageCreateManyInput {
    return {
      id: m.envelope.id,
      topic: m.envelope.topic,
      deviceId: m.deviceId,
      payload: m.payloadForStorage === null ? Prisma.DbNull : (m.payloadForStorage as Prisma.InputJsonValue),
      rawPayload: m.rawPayload,
      rawEncoding: m.rawEncoding,
      payloadFormat: m.payloadFormat,
      payloadSize: m.payloadSize,
      messageType: m.messageType,
      qos: m.envelope.qos,
      retained: m.envelope.retain,
      receivedAt: m.envelope.receivedAt,
      deviceTimestamp: m.deviceTimestamp,
      processingStatus: m.status,
      processingError: m.issues.length ? m.issues.join('; ').slice(0, 10_000) : null,
      dedupKey: m.dedupKey,
      persistAttempts: attempts,
    };
  }

  /**
   * Inserts messages, skipping ones that already exist (same id from a spool replay, or same
   * dedup key). Returns the ids that were actually inserted.
   */
  async insertMany(tx: DbClient, rows: Prisma.MqttMessageCreateManyInput[]): Promise<Set<string>> {
    if (rows.length === 0) return new Set();
    const inserted = await tx.mqttMessage.createManyAndReturn({ data: rows, skipDuplicates: true, select: { id: true } });
    return new Set(inserted.map((r) => r.id));
  }

  private where(q: Omit<MessageQuery, 'page' | 'limit'>): Prisma.MqttMessageWhereInput {
    const where: Prisma.MqttMessageWhereInput = {};
    if (q.deviceId) where.deviceId = q.deviceId;
    if (q.topic) {
      // Exact topic, or a prefix filter ending in "/#".
      where.topic = q.topic.endsWith('/#') ? { startsWith: q.topic.slice(0, -1) } : q.topic === '#' ? undefined : q.topic;
    }
    if (q.processingStatus) where.processingStatus = q.processingStatus;
    if (q.startDate || q.endDate) where.receivedAt = { gte: q.startDate, lte: q.endDate };
    return where;
  }

  async list(q: MessageQuery) {
    const where = this.where(q);
    const [items, total] = await Promise.all([
      this.db.mqttMessage.findMany({
        where,
        orderBy: [{ receivedAt: 'desc' }, { id: 'desc' }],
        skip: (q.page - 1) * q.limit,
        take: q.limit,
        ...(q.includeRaw ? {} : { select: LIST_SELECT_WITHOUT_RAW }),
      }),
      this.db.mqttMessage.count({ where }),
    ]);
    return { items, total };
  }

  findById(id: string) {
    return this.db.mqttMessage.findUnique({ where: { id }, include: { telemetry: { orderBy: { recordedAt: 'asc' } } } });
  }

  latestForDevice(deviceId: string) {
    return this.db.mqttMessage.findFirst({ where: { deviceId }, orderBy: [{ receivedAt: 'desc' }, { id: 'desc' }] });
  }

  async statistics(dayStartTimezone: string) {
    const rows = await this.db.$queryRaw<
      Array<{ total: bigint; failed: bigint; ok: bigint; unauthorized: bigint; today: bigint; last_received_at: Date | null }>
    >`
      SELECT
        count(*)                                                                              AS total,
        count(*) FILTER (WHERE processing_status IN ('invalid_payload', 'failed'))            AS failed,
        count(*) FILTER (WHERE processing_status IN ('processed', 'processed_with_warnings', 'raw_only')) AS ok,
        count(*) FILTER (WHERE processing_status IN ('unauthorized_device', 'unknown_device')) AS unauthorized,
        count(*) FILTER (WHERE received_at >= (date_trunc('day', now() AT TIME ZONE ${dayStartTimezone}) AT TIME ZONE ${dayStartTimezone})) AS today,
        max(received_at)                                                                      AS last_received_at
      FROM mqtt_messages`;
    const r = rows[0]!;
    const byStatus = await this.db.mqttMessage.groupBy({ by: ['processingStatus'], _count: { _all: true } });
    return {
      total: Number(r.total),
      failed: Number(r.failed),
      ok: Number(r.ok),
      unauthorized: Number(r.unauthorized),
      today: Number(r.today),
      lastReceivedAt: r.last_received_at,
      byStatus: Object.fromEntries(byStatus.map((b) => [b.processingStatus, b._count._all])),
    };
  }
}
