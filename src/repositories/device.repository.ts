import { Prisma, type PrismaClient } from '../generated/prisma/client.js';
import type { DbClient } from './message.repository.js';

export interface DeviceQuery {
  page: number;
  limit: number;
  authorized?: boolean | undefined;
  connectionStatus?: string | undefined;
  search?: string | undefined;
}

export interface LastSeenUpdate {
  deviceId: string;
  seenAt: Date;
  /** Explicit status reported by the device, or null for "a message arrived" (=> online). */
  status: string | null;
}

export class DeviceRepository {
  constructor(private readonly db: PrismaClient) {}

  findManyByDeviceIds(deviceIds: string[]) {
    return this.db.device.findMany({
      where: { deviceId: { in: deviceIds } },
      select: { deviceId: true, authorized: true },
    });
  }

  /** Registers devices that do not exist yet (existing rows, including blocked ones, are untouched). */
  async registerDiscovered(deviceIds: string[], authorized: boolean): Promise<void> {
    if (deviceIds.length === 0) return;
    await this.db.device.createMany({
      data: deviceIds.map((deviceId) => ({
        deviceId,
        authorized,
        registrationSource: authorized ? 'auto' : 'discovered',
        connectionStatus: 'unknown',
      })),
      skipDuplicates: true,
    });
  }

  /**
   * Updates last_seen_at / connection_status for a batch of devices in one statement.
   * Older messages (e.g. replays) never move last_seen_at backwards or override a newer status.
   */
  async touchLastSeen(tx: DbClient, updates: LastSeenUpdate[]): Promise<void> {
    if (updates.length === 0) return;
    // Deterministic order reduces lock contention/deadlocks between concurrent workers.
    const payload = JSON.stringify(
      [...updates]
        .sort((a, b) => a.deviceId.localeCompare(b.deviceId))
        .map((u) => ({ device_id: u.deviceId, seen: u.seenAt.toISOString(), status: u.status })),
    );
    await tx.$executeRaw`
      UPDATE devices AS d
      SET last_seen_at = v.seen,
          connection_status = COALESCE(v.status, 'online'),
          updated_at = now()
      FROM jsonb_to_recordset(${payload}::jsonb) AS v(device_id text, seen timestamptz, status text)
      WHERE d.device_id = v.device_id
        AND (d.last_seen_at IS NULL OR d.last_seen_at <= v.seen)`;
  }

  /** Marks devices that stopped sending messages as offline. Returns the number of devices updated. */
  markStaleOffline(olderThan: Date): Promise<number> {
    return this.db.$executeRaw`
      UPDATE devices SET connection_status = 'offline', updated_at = now()
      WHERE connection_status = 'online' AND last_seen_at < ${olderThan}`;
  }

  private where(q: Omit<DeviceQuery, 'page' | 'limit'>): Prisma.DeviceWhereInput {
    const where: Prisma.DeviceWhereInput = {};
    if (q.authorized !== undefined) where.authorized = q.authorized;
    if (q.connectionStatus) where.connectionStatus = q.connectionStatus;
    if (q.search) {
      where.OR = [
        { deviceId: { contains: q.search, mode: 'insensitive' } },
        { deviceName: { contains: q.search, mode: 'insensitive' } },
      ];
    }
    return where;
  }

  async list(q: DeviceQuery) {
    const where = this.where(q);
    const [items, total] = await Promise.all([
      this.db.device.findMany({
        where,
        orderBy: [{ lastSeenAt: { sort: 'desc', nulls: 'last' } }, { deviceId: 'asc' }],
        skip: (q.page - 1) * q.limit,
        take: q.limit,
      }),
      this.db.device.count({ where }),
    ]);
    return { items, total };
  }

  findByDeviceId(deviceId: string) {
    return this.db.device.findUnique({ where: { deviceId } });
  }

  create(data: { deviceId: string; deviceName?: string | null | undefined; deviceType?: string | null | undefined; authorized: boolean; metadata?: Record<string, unknown> | undefined }) {
    return this.db.device.create({
      data: {
        deviceId: data.deviceId,
        deviceName: data.deviceName ?? null,
        deviceType: data.deviceType ?? null,
        authorized: data.authorized,
        registrationSource: 'manual',
        metadata: (data.metadata ?? {}) as Prisma.InputJsonValue,
      },
    });
  }

  update(
    deviceId: string,
    data: { deviceName?: string | null | undefined; deviceType?: string | null | undefined; authorized?: boolean | undefined; metadata?: Record<string, unknown> | undefined },
  ) {
    return this.db.device.update({
      where: { deviceId },
      data: {
        ...(data.deviceName !== undefined ? { deviceName: data.deviceName } : {}),
        ...(data.deviceType !== undefined ? { deviceType: data.deviceType } : {}),
        ...(data.authorized !== undefined ? { authorized: data.authorized } : {}),
        ...(data.metadata !== undefined ? { metadata: data.metadata as Prisma.InputJsonValue } : {}),
      },
    });
  }

  async counts(activeSince: Date) {
    const rows = await this.db.$queryRaw<Array<{ total: bigint; active: bigint; authorized: bigint }>>`
      SELECT count(*) AS total,
             count(*) FILTER (WHERE last_seen_at >= ${activeSince}) AS active,
             count(*) FILTER (WHERE authorized) AS authorized
      FROM devices`;
    const r = rows[0]!;
    return { total: Number(r.total), active: Number(r.active), authorized: Number(r.authorized) };
  }
}
