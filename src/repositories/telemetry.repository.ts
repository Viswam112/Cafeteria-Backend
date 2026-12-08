import type { Prisma, PrismaClient } from '../generated/prisma/client.js';
import type { DbClient } from './message.repository.js';

export interface TelemetryQuery {
  deviceId: string;
  page: number;
  limit: number;
  startDate?: Date | undefined;
  endDate?: Date | undefined;
}

export class TelemetryRepository {
  constructor(private readonly db: PrismaClient) {}

  async insertMany(tx: DbClient, rows: Prisma.DeviceTelemetryCreateManyInput[]): Promise<number> {
    if (rows.length === 0) return 0;
    const res = await tx.deviceTelemetry.createMany({ data: rows });
    return res.count;
  }

  private where(q: Omit<TelemetryQuery, 'page' | 'limit'>): Prisma.DeviceTelemetryWhereInput {
    const where: Prisma.DeviceTelemetryWhereInput = { deviceId: q.deviceId };
    if (q.startDate || q.endDate) where.recordedAt = { gte: q.startDate, lte: q.endDate };
    return where;
  }

  async list(q: TelemetryQuery) {
    const where = this.where(q);
    const [items, total] = await Promise.all([
      this.db.deviceTelemetry.findMany({
        where,
        orderBy: [{ recordedAt: 'desc' }, { id: 'desc' }],
        skip: (q.page - 1) * q.limit,
        take: q.limit,
      }),
      this.db.deviceTelemetry.count({ where }),
    ]);
    return { items, total };
  }

  latestForDevice(deviceId: string) {
    return this.db.deviceTelemetry.findFirst({ where: { deviceId }, orderBy: [{ recordedAt: 'desc' }, { id: 'desc' }] });
  }

  /** Most recent non-null value of each metric (each lookup uses the device/recorded_at index). */
  async lastKnownValues(deviceId: string) {
    const rows = await this.db.$queryRaw<
      Array<{ metric: string; value: number; recorded_at: Date }>
    >`
      SELECT 'temperature' AS metric, value, recorded_at FROM (SELECT temperature AS value, recorded_at FROM device_telemetry WHERE device_id = ${deviceId} AND temperature IS NOT NULL ORDER BY recorded_at DESC LIMIT 1) t
      UNION ALL SELECT 'humidity', value, recorded_at FROM (SELECT humidity AS value, recorded_at FROM device_telemetry WHERE device_id = ${deviceId} AND humidity IS NOT NULL ORDER BY recorded_at DESC LIMIT 1) h
      UNION ALL SELECT 'latitude', value, recorded_at FROM (SELECT latitude AS value, recorded_at FROM device_telemetry WHERE device_id = ${deviceId} AND latitude IS NOT NULL ORDER BY recorded_at DESC LIMIT 1) la
      UNION ALL SELECT 'longitude', value, recorded_at FROM (SELECT longitude AS value, recorded_at FROM device_telemetry WHERE device_id = ${deviceId} AND longitude IS NOT NULL ORDER BY recorded_at DESC LIMIT 1) lo
      UNION ALL SELECT 'speed', value, recorded_at FROM (SELECT speed AS value, recorded_at FROM device_telemetry WHERE device_id = ${deviceId} AND speed IS NOT NULL ORDER BY recorded_at DESC LIMIT 1) s
      UNION ALL SELECT 'batteryLevel', value, recorded_at FROM (SELECT battery_level AS value, recorded_at FROM device_telemetry WHERE device_id = ${deviceId} AND battery_level IS NOT NULL ORDER BY recorded_at DESC LIMIT 1) b`;
    const out: Record<string, { value: number; recordedAt: Date }> = {};
    for (const r of rows) out[r.metric] = { value: Number(r.value), recordedAt: r.recorded_at };
    return out;
  }
}
