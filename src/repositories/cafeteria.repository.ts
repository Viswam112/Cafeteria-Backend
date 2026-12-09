import type { Prisma } from '../generated/prisma/client.js';
import type { Database } from '../config/database.js';

/** Bucket sizes accepted by the history queries (PostgreSQL interval literals). */
export const HISTORY_INTERVALS = {
  '1m': '1 minute',
  '5m': '5 minutes',
  '15m': '15 minutes',
  '30m': '30 minutes',
  '1h': '1 hour',
  '1d': '1 day',
  '1w': '7 days',
} as const;
// Buckets are binned from a Monday origin (TIMESTAMP '2000-01-03'), so weekly buckets run Monday–Sunday.
export type HistoryInterval = keyof typeof HISTORY_INTERVALS;

export const HISTORY_INTERVAL_MS: Record<HistoryInterval, number> = {
  '1m': 60_000,
  '5m': 300_000,
  '15m': 900_000,
  '30m': 1_800_000,
  '1h': 3_600_000,
  '1d': 86_400_000,
  '1w': 604_800_000,
};

export interface HistoryRange {
  deviceId: string;
  start: Date;
  end: Date;
  interval: HistoryInterval;
  /** IANA time zone the buckets are aligned to (hour and day boundaries). */
  timeZone: string;
}

export interface OccupancyBucketRow {
  bucket: Date;
  avg: number;
  min: number;
  max: number;
  count: bigint;
}

export interface CounterBucketRow extends OccupancyBucketRow {
  counter: string;
}

export interface EntranceBucketRow {
  bucket: Date;
  entrance: string;
  flow_in: bigint;
  flow_out: bigint;
  readings: bigint;
}

/** How far back to look for the reading just before a range, to compute the first delta. */
const PRIOR_READING_LOOKBACK = '7 days';

export class CafeteriaRepository {
  constructor(private readonly db: Database) {}

  // ------------------------------------------------------------------ definitions

  list() {
    return this.db.cafeteria.findMany({ orderBy: [{ createdAt: 'asc' }, { id: 'asc' }] });
  }

  get(id: string) {
    return this.db.cafeteria.findUnique({ where: { id } });
  }

  findByNameInsensitive(name: string) {
    return this.db.cafeteria.findFirst({ where: { name: { equals: name, mode: 'insensitive' } } });
  }

  create(data: Prisma.CafeteriaCreateInput) {
    return this.db.cafeteria.create({ data });
  }

  update(id: string, data: Prisma.CafeteriaUpdateInput) {
    return this.db.cafeteria.update({ where: { id }, data });
  }

  async delete(id: string): Promise<boolean> {
    const { count } = await this.db.cafeteria.deleteMany({ where: { id } });
    return count > 0;
  }

  // ------------------------------------------------------------------ live (latest message per table)

  /** Latest total occupancy of each device. */
  async latestOccupancyByDevice(deviceIds: string[]) {
    if (!deviceIds.length) return [];
    return this.db.$queryRaw<Array<{ device_id: string; total_occupancy: number; recorded_at: Date }>>`
      SELECT d.device_id, o.total_occupancy, o.recorded_at
      FROM unnest(${deviceIds}::text[]) AS d(device_id)
      CROSS JOIN LATERAL (
        SELECT total_occupancy, recorded_at FROM cafeteria_occupancy
        WHERE device_id = d.device_id
        ORDER BY recorded_at DESC LIMIT 1
      ) o`;
  }

  /** Counter rows of the most recent counter-status message of a device. */
  latestCounters(deviceId: string) {
    return this.db.$queryRaw<Array<{ counter: string; queue_count: number | null; status: string | null; recorded_at: Date }>>`
      SELECT counter, queue_count, status, recorded_at FROM counter_status
      WHERE message_id = (
        SELECT message_id FROM counter_status WHERE device_id = ${deviceId}
        ORDER BY recorded_at DESC, id DESC LIMIT 1
      )
      ORDER BY id`;
  }

  /** Entrance rows (cumulative in/out) of the most recent occupancy message of a device. */
  latestEntrances(deviceId: string) {
    return this.db.$queryRaw<Array<{ entrance: string; count_in: number | null; count_out: number | null; recorded_at: Date }>>`
      SELECT entrance, count_in, count_out, recorded_at FROM entrance_counts
      WHERE message_id = (
        SELECT message_id FROM entrance_counts WHERE device_id = ${deviceId}
        ORDER BY recorded_at DESC, id DESC LIMIT 1
      )
      ORDER BY entrance`;
  }

  // ------------------------------------------------------------------ history (time buckets)

  occupancyHistory(r: HistoryRange) {
    const step = HISTORY_INTERVALS[r.interval];
    return this.db.$queryRaw<OccupancyBucketRow[]>`
      SELECT date_bin(${step}::interval, recorded_at AT TIME ZONE ${r.timeZone}, TIMESTAMP '2000-01-03') AT TIME ZONE ${r.timeZone} AS bucket,
             avg(total_occupancy)::float8 AS avg,
             min(total_occupancy)         AS min,
             max(total_occupancy)         AS max,
             count(*)                     AS count
      FROM cafeteria_occupancy
      WHERE device_id = ${r.deviceId} AND recorded_at >= ${r.start} AND recorded_at <= ${r.end}
      GROUP BY 1
      ORDER BY 1`;
  }

  /** Readings outside 0..maxQueue are sensor glitches and are left out. */
  counterHistory(r: HistoryRange, maxQueue: number) {
    const step = HISTORY_INTERVALS[r.interval];
    return this.db.$queryRaw<CounterBucketRow[]>`
      SELECT date_bin(${step}::interval, recorded_at AT TIME ZONE ${r.timeZone}, TIMESTAMP '2000-01-03') AT TIME ZONE ${r.timeZone} AS bucket,
             counter,
             avg(queue_count)::float8 AS avg,
             min(queue_count)         AS min,
             max(queue_count)         AS max,
             count(queue_count)       AS count
      FROM counter_status
      WHERE device_id = ${r.deviceId} AND recorded_at >= ${r.start} AND recorded_at <= ${r.end} AND queue_count BETWEEN 0 AND ${maxQueue}
      GROUP BY 1, 2
      ORDER BY 1, 2`;
  }

  /**
   * People that passed each entrance per bucket, derived from the sensor's cumulative counters.
   *
   * - The flow is the increase of the counter's running maximum. Readings that dip slightly
   *   (the sensor sometimes sends two messages with the same timestamp and different values)
   *   therefore add nothing, and the recovery after a dip is not counted twice.
   * - A drop below half of the previous value is a counter reset: a new segment starts and
   *   its first value is the increment.
   * - The reading just before the range is included so the first increment inside the
   *   range is counted.
   */
  entranceHistory(r: HistoryRange) {
    const step = HISTORY_INTERVALS[r.interval];
    return this.db.$queryRaw<EntranceBucketRow[]>`
      WITH prior AS (
        SELECT DISTINCT ON (entrance) entrance, recorded_at, count_in, count_out
        FROM entrance_counts
        WHERE device_id = ${r.deviceId}
          AND recorded_at < ${r.start}
          AND recorded_at >= ${r.start}::timestamptz - ${PRIOR_READING_LOOKBACK}::interval
        ORDER BY entrance, recorded_at DESC, count_in DESC NULLS LAST
      ),
      readings AS (
        SELECT entrance, recorded_at, count_in, count_out FROM entrance_counts
        WHERE device_id = ${r.deviceId} AND recorded_at >= ${r.start} AND recorded_at <= ${r.end}
        UNION ALL
        SELECT entrance, recorded_at, count_in, count_out FROM prior
      ),
      series AS (
        SELECT entrance, recorded_at, 'in' AS dir, count_in AS v FROM readings WHERE count_in IS NOT NULL
        UNION ALL
        SELECT entrance, recorded_at, 'out' AS dir, count_out AS v FROM readings WHERE count_out IS NOT NULL
      ),
      flagged AS (
        SELECT *, CASE WHEN v < 0.5 * lag(v) OVER w THEN 1 ELSE 0 END AS reset
        FROM series
        WINDOW w AS (PARTITION BY entrance, dir ORDER BY recorded_at, v)
      ),
      segmented AS (
        SELECT *, sum(reset) OVER (PARTITION BY entrance, dir ORDER BY recorded_at, v ROWS UNBOUNDED PRECEDING) AS seg
        FROM flagged
      ),
      peaks AS (
        SELECT *, max(v) OVER (PARTITION BY entrance, dir, seg ORDER BY recorded_at, v ROWS UNBOUNDED PRECEDING) AS hi
        FROM segmented
      ),
      deltas AS (
        SELECT entrance, recorded_at, dir,
               CASE WHEN reset = 1 THEN hi
                    ELSE COALESCE(hi - lag(hi) OVER (PARTITION BY entrance, dir, seg ORDER BY recorded_at, v), 0)
               END AS d
        FROM peaks
      )
      SELECT date_bin(${step}::interval, recorded_at AT TIME ZONE ${r.timeZone}, TIMESTAMP '2000-01-03') AT TIME ZONE ${r.timeZone} AS bucket,
             entrance,
             COALESCE(sum(d) FILTER (WHERE dir = 'in'), 0)::bigint  AS flow_in,
             COALESCE(sum(d) FILTER (WHERE dir = 'out'), 0)::bigint AS flow_out,
             count(*) FILTER (WHERE dir = 'in') AS readings
      FROM deltas
      WHERE recorded_at >= ${r.start}
      GROUP BY 1, 2
      ORDER BY 1, 2`;
  }
}
