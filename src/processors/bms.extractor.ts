/**
 * Extracts cafeteria BMS data from JSON payloads into structured rows.
 *
 * Payloads are recognised by shape, so new counters / entrances need no code change:
 *  - counter status: "<Name>Q": <queue length> paired with "<Name>T": "<status text>"
 *      { "TandoorQ": 0, "TandoorT": "Ready to Serve", ... }
 *  - occupancy:      "Total_Occupancy": <n> and "<Entrance><N>_in" / "<Entrance><N>_out": <count>
 *      { "Total_Occupancy": 216, "CafeteriaEntry1_in": 3318, "CafeteriaEntry1_out": 2498, ... }
 *
 * Pure function: no I/O, never throws.
 */

export interface CounterStatusRow {
  counter: string;
  queueCount: number | null;
  status: string | null;
}

export interface EntranceCountRow {
  entrance: string;
  countIn: number | null;
  countOut: number | null;
}

export interface BmsExtraction {
  counters: CounterStatusRow[];
  /** null when the payload is not an occupancy payload. */
  totalOccupancy: number | null;
  entrances: EntranceCountRow[];
}

const MAX_NAME = 64;
const MAX_STATUS = 128;
const ENTRANCE_RE = /^(.+?)_(in|out)$/i;

function toInt(v: unknown): number | null {
  const n = typeof v === 'number' ? v : typeof v === 'string' && v.trim() !== '' ? Number(v) : NaN;
  if (!Number.isFinite(n)) return null;
  const r = Math.round(n);
  return r >= -2_147_483_648 && r <= 2_147_483_647 ? r : null;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

export function extractBms(payload: unknown): BmsExtraction | null {
  if (!isPlainObject(payload)) return null;

  // ---- counter status: pair <Name>Q with <Name>T
  const counters: CounterStatusRow[] = [];
  for (const [key, value] of Object.entries(payload)) {
    if (key.length < 2 || !key.endsWith('Q')) continue;
    const name = key.slice(0, -1);
    const statusKey = `${name}T`;
    if (!(statusKey in payload)) continue;
    const statusVal = payload[statusKey];
    const queueCount = toInt(value);
    const status = typeof statusVal === 'string' ? statusVal.trim().slice(0, MAX_STATUS) : statusVal == null ? null : String(statusVal).slice(0, MAX_STATUS);
    if (queueCount === null && status === null) continue;
    counters.push({ counter: name.slice(0, MAX_NAME), queueCount, status });
  }

  // ---- occupancy + entrance in/out counts
  let totalOccupancy: number | null = null;
  const entranceMap = new Map<string, EntranceCountRow>();
  for (const [key, value] of Object.entries(payload)) {
    if (key.toLowerCase() === 'total_occupancy') {
      totalOccupancy = toInt(value);
      continue;
    }
    const m = ENTRANCE_RE.exec(key);
    if (!m) continue;
    const n = toInt(value);
    if (n === null) continue;
    const entrance = m[1]!.slice(0, MAX_NAME);
    const row = entranceMap.get(entrance) ?? { entrance, countIn: null, countOut: null };
    if (m[2]!.toLowerCase() === 'in') row.countIn = n;
    else row.countOut = n;
    entranceMap.set(entrance, row);
  }
  // Only treat *_in/_out keys as entrances in an occupancy payload, to avoid false matches.
  const isOccupancy = totalOccupancy !== null || [...entranceMap.values()].some((e) => e.countIn !== null && e.countOut !== null);
  const entrances = isOccupancy ? [...entranceMap.values()] : [];

  if (!counters.length && !isOccupancy) return null;
  return { counters, totalOccupancy: isOccupancy ? totalOccupancy : null, entrances };
}
