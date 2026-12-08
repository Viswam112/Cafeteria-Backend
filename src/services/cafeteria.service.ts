import type { Prisma } from '../generated/prisma/client.js';
import {
  HISTORY_INTERVAL_MS,
  type CafeteriaRepository,
  type HistoryInterval,
} from '../repositories/cafeteria.repository.js';

/** Default queue length treated as 100 % load when a cafeteria does not configure one. */
export const DEFAULT_QUEUE_CAPACITY = 20;
/** Upper bound on buckets one history request may return. */
export const MAX_HISTORY_BUCKETS = 10_000;
/** Longest range one history request may cover. */
export const MAX_HISTORY_RANGE_MS = 92 * 86_400_000;

export interface CounterConfig {
  id?: string;
  name: string;
  /** Prefix of the payload keys "<sensorKey>Q" / "<sensorKey>T". Defaults to the name without spaces. */
  sensorKey?: string;
  [extra: string]: unknown;
}

export interface EntranceConfig {
  key: string;
  name?: string;
  [extra: string]: unknown;
}

export interface CafeteriaConfig {
  counters?: CounterConfig[];
  entrances?: EntranceConfig[];
  queueCapacity?: number;
  [extra: string]: unknown;
}

export interface CafeteriaInput {
  name: string;
  location?: string;
  totalSeats: number;
  deviceId?: string | null;
  config?: CafeteriaConfig;
}

type CafeteriaRow = NonNullable<Awaited<ReturnType<CafeteriaRepository['get']>>>;

export class CafeteriaNameConflictError extends Error {
  override name = 'CafeteriaNameConflictError';
}

export class HistoryRangeError extends Error {
  override name = 'HistoryRangeError';
}

/** "TwoGood" -> "Two Good", "CafeteriaEntry1" -> "Cafeteria Entry 1". */
export function humanize(key: string): string {
  return key
    .replace(/[_-]+/g, ' ')
    .replace(/([a-z])([A-Z])/g, '$1 $2')
    .replace(/([A-Za-z])(\d)/g, '$1 $2')
    .replace(/\s+/g, ' ')
    .trim();
}

/** Sensor key derived from a display name: "Two Good" -> "TwoGood". */
export function sensorKeyFor(counter: Pick<CounterConfig, 'name' | 'sensorKey'>): string {
  return (counter.sensorKey?.trim() || counter.name.replace(/[^A-Za-z0-9]/g, '')).toLowerCase();
}

function configOf(row: CafeteriaRow): CafeteriaConfig {
  const c = row.config;
  return c && typeof c === 'object' && !Array.isArray(c) ? (c as CafeteriaConfig) : {};
}

function toDto(row: CafeteriaRow) {
  return {
    id: row.id,
    name: row.name,
    location: row.location,
    totalSeats: row.totalSeats,
    deviceId: row.deviceId,
    config: configOf(row),
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}
export type CafeteriaDto = ReturnType<typeof toDto>;

export interface HistoryQuery {
  start: Date;
  end: Date;
  interval: HistoryInterval;
}

/**
 * Cafeteria definitions (stored in `cafeterias`) joined with the live and historical BMS
 * data of the device each cafeteria is mapped to.
 */
export class CafeteriaService {
  constructor(
    private readonly repo: CafeteriaRepository,
    private readonly timeZone: string,
    private readonly staleAfterSeconds: number,
    /** Queue readings above this are treated as sensor glitches (no valid reading). */
    private readonly maxValidQueue = 100,
  ) {}

  // ------------------------------------------------------------------ definitions

  async list() {
    const rows = await this.repo.list();
    const deviceIds = [...new Set(rows.map((r) => r.deviceId).filter((d): d is string => !!d))];
    const latest = new Map((await this.repo.latestOccupancyByDevice(deviceIds)).map((o) => [o.device_id, o]));
    return rows.map((row) => {
      const o = row.deviceId ? latest.get(row.deviceId) : undefined;
      return {
        ...toDto(row),
        currentOccupancy: o?.total_occupancy ?? null,
        lastUpdatedAt: o?.recorded_at ?? null,
      };
    });
  }

  async get(id: string): Promise<CafeteriaDto | null> {
    const row = await this.repo.get(id);
    return row ? toDto(row) : null;
  }

  async create(input: CafeteriaInput, createdBy: string): Promise<CafeteriaDto> {
    await this.assertNameFree(input.name);
    const row = await this.repo.create({
      name: input.name,
      location: input.location ?? '',
      totalSeats: input.totalSeats,
      deviceId: input.deviceId ?? null,
      config: (input.config ?? {}) as Prisma.InputJsonValue,
      createdBy,
    });
    return toDto(row);
  }

  async update(id: string, patch: Partial<CafeteriaInput>): Promise<CafeteriaDto | null> {
    const existing = await this.repo.get(id);
    if (!existing) return null;
    if (patch.name !== undefined) await this.assertNameFree(patch.name, id);
    const row = await this.repo.update(id, {
      ...(patch.name !== undefined ? { name: patch.name } : {}),
      ...(patch.location !== undefined ? { location: patch.location } : {}),
      ...(patch.totalSeats !== undefined ? { totalSeats: patch.totalSeats } : {}),
      ...(patch.deviceId !== undefined ? { deviceId: patch.deviceId } : {}),
      ...(patch.config !== undefined ? { config: patch.config as Prisma.InputJsonValue } : {}),
    });
    return toDto(row);
  }

  delete(id: string): Promise<boolean> {
    return this.repo.delete(id);
  }

  private async assertNameFree(name: string, exceptId?: string) {
    const clash = await this.repo.findByNameInsensitive(name);
    if (clash && clash.id !== exceptId) throw new CafeteriaNameConflictError('A cafeteria with this name already exists');
  }

  // ------------------------------------------------------------------ live

  /** Latest occupancy, counter queues and entrance totals of a cafeteria's device. */
  async live(cafeteria: CafeteriaDto) {
    const config = cafeteria.config;
    const queueCapacity = config.queueCapacity && config.queueCapacity > 0 ? config.queueCapacity : DEFAULT_QUEUE_CAPACITY;
    if (!cafeteria.deviceId) {
      return {
        cafeteriaId: cafeteria.id,
        deviceId: null,
        currentOccupancy: null,
        occupancyUpdatedAt: null,
        countersUpdatedAt: null,
        stale: true,
        queueCapacity,
        counters: this.mergeCounters(config, [], queueCapacity),
        entrances: [],
      };
    }
    const [occ, counters, entrances] = await Promise.all([
      this.repo.latestOccupancyByDevice([cafeteria.deviceId]),
      this.repo.latestCounters(cafeteria.deviceId),
      this.repo.latestEntrances(cafeteria.deviceId),
    ]);
    const o = occ[0];
    const latest = [o?.recorded_at, counters[0]?.recorded_at].filter((d): d is Date => !!d).map((d) => d.getTime());
    const newest = latest.length ? Math.max(...latest) : null;
    const entranceNames = new Map((config.entrances ?? []).map((e) => [e.key.toLowerCase(), e.name]));
    return {
      cafeteriaId: cafeteria.id,
      deviceId: cafeteria.deviceId,
      currentOccupancy: o?.total_occupancy ?? null,
      occupancyUpdatedAt: o?.recorded_at ?? null,
      countersUpdatedAt: counters[0]?.recorded_at ?? null,
      stale: newest === null || Date.now() - newest > this.staleAfterSeconds * 1000,
      queueCapacity,
      counters: this.mergeCounters(config, counters, queueCapacity),
      entrances: entrances.map((e) => ({
        key: e.entrance,
        name: entranceNames.get(e.entrance.toLowerCase()) || humanize(e.entrance),
        totalIn: e.count_in,
        totalOut: e.count_out,
        recordedAt: e.recorded_at,
      })),
    };
  }

  /**
   * Configured counters, in configuration order, with their latest reading. Without a
   * configuration every counter reported by the device is listed.
   */
  private mergeCounters(
    config: CafeteriaConfig,
    rows: Array<{ counter: string; queue_count: number | null; status: string | null; recorded_at: Date }>,
    queueCapacity: number,
  ) {
    const byKey = new Map(rows.map((r) => [r.counter.toLowerCase(), r]));
    const configured: CounterConfig[] = config.counters?.length
      ? config.counters
      : rows.map((r) => ({ name: humanize(r.counter), sensorKey: r.counter }));
    return configured.map((c) => {
      const key = sensorKeyFor(c);
      const r = byKey.get(key);
      const raw = r?.queue_count ?? null;
      const queue = raw !== null && raw >= 0 && raw <= this.maxValidQueue ? raw : null;
      return {
        id: c.id ?? key,
        name: c.name,
        sensorKey: r?.counter ?? c.sensorKey ?? c.name.replace(/[^A-Za-z0-9]/g, ''),
        queue,
        status: r?.status ?? null,
        load: queue === null ? null : Math.min(100, Math.round((Math.max(0, queue) / queueCapacity) * 100)),
        recordedAt: r?.recorded_at ?? null,
      };
    });
  }

  // ------------------------------------------------------------------ history

  private assertRange(q: HistoryQuery) {
    const span = q.end.getTime() - q.start.getTime();
    if (span <= 0) throw new HistoryRangeError('start must be earlier than end');
    if (span > MAX_HISTORY_RANGE_MS) throw new HistoryRangeError('The range may cover at most 92 days');
    if (span / HISTORY_INTERVAL_MS[q.interval] > MAX_HISTORY_BUCKETS) {
      throw new HistoryRangeError(`Too many buckets for this range; use a larger interval (at most ${MAX_HISTORY_BUCKETS} buckets)`);
    }
  }

  private range(deviceId: string, q: HistoryQuery) {
    return { deviceId, start: q.start, end: q.end, interval: q.interval, timeZone: this.timeZone };
  }

  async occupancyHistory(cafeteria: CafeteriaDto, q: HistoryQuery) {
    this.assertRange(q);
    const rows = cafeteria.deviceId ? await this.repo.occupancyHistory(this.range(cafeteria.deviceId, q)) : [];
    return rows.map((r) => ({
      timestamp: r.bucket,
      totalOccupancy: Math.round(r.avg * 100) / 100,
      min: r.min,
      max: r.max,
      count: Number(r.count),
    }));
  }

  async counterHistory(cafeteria: CafeteriaDto, q: HistoryQuery) {
    this.assertRange(q);
    const rows = cafeteria.deviceId ? await this.repo.counterHistory(this.range(cafeteria.deviceId, q), this.maxValidQueue) : [];
    const names = new Map((cafeteria.config.counters ?? []).map((c) => [sensorKeyFor(c), c.name]));
    const counters = new Map<string, { key: string; name: string }>();
    const buckets = new Map<number, { timestamp: Date; values: Record<string, { avg: number; min: number; max: number; count: number }> }>();
    for (const r of rows) {
      if (!counters.has(r.counter)) counters.set(r.counter, { key: r.counter, name: names.get(r.counter.toLowerCase()) ?? humanize(r.counter) });
      const t = r.bucket.getTime();
      const b = buckets.get(t) ?? { timestamp: r.bucket, values: {} };
      b.values[r.counter] = { avg: Math.round(r.avg * 100) / 100, min: r.min, max: r.max, count: Number(r.count) };
      buckets.set(t, b);
    }
    return { counters: [...counters.values()], buckets: [...buckets.values()] };
  }

  async entranceHistory(cafeteria: CafeteriaDto, q: HistoryQuery) {
    this.assertRange(q);
    const rows = cafeteria.deviceId ? await this.repo.entranceHistory(this.range(cafeteria.deviceId, q)) : [];
    const names = new Map((cafeteria.config.entrances ?? []).map((e) => [e.key.toLowerCase(), e.name]));
    const entrances = new Map<string, { key: string; name: string }>();
    const buckets = new Map<number, { timestamp: Date; values: Record<string, { in: number; out: number }> }>();
    for (const r of rows) {
      if (!entrances.has(r.entrance)) entrances.set(r.entrance, { key: r.entrance, name: names.get(r.entrance.toLowerCase()) || humanize(r.entrance) });
      const t = r.bucket.getTime();
      const b = buckets.get(t) ?? { timestamp: r.bucket, values: {} };
      b.values[r.entrance] = { in: Number(r.flow_in), out: Number(r.flow_out) };
      buckets.set(t, b);
    }
    const list = [...entrances.values()].sort((a, b) => a.key.localeCompare(b.key, 'en', { numeric: true }));
    return { entrances: list, buckets: [...buckets.values()] };
  }
}
