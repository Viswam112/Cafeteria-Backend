import type { Prisma } from '../generated/prisma/client.js';
import type { DbClient } from './message.repository.js';
import type { PreparedMessage } from '../processors/message.processor.js';
import { extractBms } from '../processors/bms.extractor.js';

export interface BmsRows {
  counters: Prisma.CounterStatusCreateManyInput[];
  occupancy: Prisma.CafeteriaOccupancyCreateManyInput[];
  entrances: Prisma.EntranceCountCreateManyInput[];
}

/** Statuses whose payload is trusted enough to be written to the structured BMS tables. */
const ACCEPTED_STATUSES = new Set(['processed', 'processed_with_warnings']);

/**
 * Builds counter_status / cafeteria_occupancy / entrance_counts rows from persisted messages.
 * Only JSON messages from an identified, authorized device are used.
 */
export function toBmsRows(messages: PreparedMessage[]): BmsRows {
  const out: BmsRows = { counters: [], occupancy: [], entrances: [] };
  for (const m of messages) {
    if (!m.deviceId || !ACCEPTED_STATUSES.has(m.status)) continue;
    const x = extractBms(m.payloadForStorage);
    if (!x) continue;
    const base = { messageId: m.envelope.id, deviceId: m.deviceId, recordedAt: m.deviceTimestamp ?? m.envelope.receivedAt };
    for (const c of x.counters) out.counters.push({ ...base, counter: c.counter, queueCount: c.queueCount, status: c.status });
    if (x.totalOccupancy !== null) out.occupancy.push({ ...base, totalOccupancy: x.totalOccupancy });
    for (const e of x.entrances) out.entrances.push({ ...base, entrance: e.entrance, countIn: e.countIn, countOut: e.countOut });
  }
  return out;
}

export class BmsRepository {
  async insertMany(tx: DbClient, rows: BmsRows): Promise<void> {
    if (rows.counters.length) await tx.counterStatus.createMany({ data: rows.counters });
    if (rows.occupancy.length) await tx.cafeteriaOccupancy.createMany({ data: rows.occupancy, skipDuplicates: true });
    if (rows.entrances.length) await tx.entranceCount.createMany({ data: rows.entrances });
  }
}
