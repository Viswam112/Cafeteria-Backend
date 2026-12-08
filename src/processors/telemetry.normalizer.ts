import {
  TELEMETRY_FIELDS,
  isPlainObject,
  toFiniteNumber,
  validateTelemetryValue,
  type NormalizedReading,
  type TelemetryField,
} from './payload.validator.js';
import { lastTopicLevel } from '../utils/topic.js';

/**
 * Converts heterogeneous device payloads into a consistent internal representation.
 *
 * It recognises common field names (temperature/temp, lat/latitude, lng/lon/longitude,
 * battery/batteryLevel/soc, ...), looks into common nested containers (data, gps, location,
 * sensors, battery, ...), supports GeoJSON points, arrays of readings, numeric strings and
 * epoch / ISO timestamps. Unknown fields never cause failures: they are carried in
 * additionalData. Invalid values are dropped from the normalized columns and reported.
 */

const normKey = (k: string) => k.toLowerCase().replace(/[\s_-]/g, '');

const FIELD_ALIASES: Record<TelemetryField, string[]> = {
  temperature: ['temperature', 'temp', 'tempc', 'temperaturec', 'tempcelsius'],
  humidity: ['humidity', 'hum', 'rh', 'relativehumidity'],
  latitude: ['latitude', 'lat'],
  longitude: ['longitude', 'lon', 'lng', 'long'],
  speed: ['speed', 'velocity', 'spd', 'speedkmh', 'speedkph', 'speedkmph'],
  batteryLevel: ['battery', 'batterylevel', 'batt', 'bat', 'batterypercent', 'batterypercentage', 'soc', 'stateofcharge'],
};
const ALIAS_TO_FIELD = new Map<string, TelemetryField>();
for (const field of TELEMETRY_FIELDS) for (const a of FIELD_ALIASES[field]) ALIAS_TO_FIELD.set(a, field);

/** Keys holding the numeric value inside an object-valued metric, e.g. battery: { level: 92 }. */
const VALUE_KEYS = ['value', 'level', 'percent', 'percentage', 'val', 'current'];
const TIMESTAMP_KEYS = new Set(['timestamp', 'ts', 'time', 'datetime', 'recordedat', 'devicetime', 'eventtime', 'date', 'createdat']);
const STATUS_KEYS = new Set(['status', 'state', 'connectionstatus', 'devicestatus']);
const TYPE_KEYS = new Set(['type', 'messagetype', 'msgtype', 'eventtype']);
const CONTAINER_KEYS = new Set([
  'data',
  'payload',
  'telemetry',
  'sensors',
  'sensor',
  'values',
  'measurements',
  'gps',
  'location',
  'position',
  'coords',
  'geo',
  'battery',
  'power',
  'env',
  'environment',
  'reading',
]);
const READING_ARRAY_KEYS = new Set(['readings', 'data', 'measurements', 'values', 'samples', 'records', 'telemetry']);
const GEO_KEYS = new Set(['location', 'position', 'geometry', 'geo', 'gps']);
const MAX_DEPTH = 3;

const STATUS_SYNONYMS: Record<string, string> = {
  online: 'online',
  connected: 'online',
  up: 'online',
  alive: 'online',
  active: 'online',
  true: 'online',
  '1': 'online',
  offline: 'offline',
  disconnected: 'offline',
  down: 'offline',
  dead: 'offline',
  lost: 'offline',
  inactive: 'offline',
  false: 'offline',
  '0': 'offline',
};

export interface NormalizerOptions {
  deviceIdFields: string[];
  messageIdFields: string[];
  maxReadings: number;
  maxClockSkewMs: number;
  now?: () => Date;
}

export interface NormalizationResult {
  payloadDeviceId: string | null;
  payloadMessageId: string | null;
  payloadMessageType: string | null;
  deviceTimestamp: Date | null;
  deviceStatus: string | null;
  readings: NormalizedReading[];
  issues: string[];
}

const MIN_TIMESTAMP_MS = Date.UTC(2000, 0, 1);

export class TelemetryNormalizer {
  private readonly deviceIdKeys: string[];
  private readonly messageIdKeys: string[];

  constructor(private readonly opts: NormalizerOptions) {
    this.deviceIdKeys = opts.deviceIdFields.map(normKey);
    this.messageIdKeys = opts.messageIdFields.map(normKey);
  }

  /** Normalizes a parsed JSON value. */
  normalizeJson(json: unknown, topic: string): NormalizationResult {
    const result: NormalizationResult = {
      payloadDeviceId: null,
      payloadMessageId: null,
      payloadMessageType: null,
      deviceTimestamp: null,
      deviceStatus: null,
      readings: [],
      issues: [],
    };

    if (typeof json === 'number' || typeof json === 'string') {
      // Scalar payload: map it to a field when the topic names one (e.g. sensors/S1/temperature).
      const field = ALIAS_TO_FIELD.get(normKey(lastTopicLevel(topic)));
      const n = toFiniteNumber(json);
      if (field && n !== null) {
        const reading = this.emptyReading();
        this.assign(reading, field, n, lastTopicLevel(topic), result.issues);
        if (this.hasMetrics(reading)) result.readings.push(reading);
      } else if (typeof json === 'string' && STATUS_KEYS.has(normKey(lastTopicLevel(topic)))) {
        result.deviceStatus = normalizeStatus(json);
      }
      return result;
    }

    if (Array.isArray(json)) {
      const objects = json.filter(isPlainObject);
      if (objects.length !== json.length) result.issues.push('array payload contains non-object elements; they were ignored for telemetry');
      if (objects[0]) {
        result.payloadDeviceId = this.findScalar(objects[0], this.deviceIdKeys);
        result.payloadMessageId = this.findScalar(objects[0], this.messageIdKeys);
      }
      this.collectReadings(objects, null, result);
      return result;
    }

    if (!isPlainObject(json)) return result; // booleans / null carry no telemetry

    result.payloadDeviceId = this.findScalar(json, this.deviceIdKeys);
    result.payloadMessageId = this.findScalar(json, this.messageIdKeys);
    for (const [k, v] of Object.entries(json)) {
      const nk = normKey(k);
      if (TYPE_KEYS.has(nk) && typeof v === 'string' && v.trim()) result.payloadMessageType = v.trim().slice(0, 128);
      if (STATUS_KEYS.has(nk) && (typeof v === 'string' || typeof v === 'boolean' || typeof v === 'number')) {
        result.deviceStatus = normalizeStatus(String(v));
      }
      if (TIMESTAMP_KEYS.has(nk) && result.deviceTimestamp === null) {
        result.deviceTimestamp = this.parseTimestamp(v, k, result.issues);
      }
    }

    // Arrays of readings nested in the object: { deviceId, readings: [ {...}, {...} ] }
    let arrayReadings = false;
    for (const [k, v] of Object.entries(json)) {
      if (READING_ARRAY_KEYS.has(normKey(k)) && Array.isArray(v) && v.some(isPlainObject)) {
        this.collectReadings(v.filter(isPlainObject), result.deviceTimestamp, result);
        arrayReadings = true;
      }
    }

    const top = this.extractReading(json, result.issues, {
      skipKeys: arrayReadings ? READING_ARRAY_KEYS : undefined,
      reportTimestampIssues: false, // already reported for the message-level timestamp
    });
    if (top && this.hasMetrics(top)) {
      top.recordedAt ??= result.deviceTimestamp;
      result.readings.unshift(top);
    }
    if (result.readings.length > this.opts.maxReadings) {
      result.issues.push(`message contained ${result.readings.length} readings; only the first ${this.opts.maxReadings} were normalized`);
      result.readings.length = this.opts.maxReadings;
    }
    return result;
  }

  /** Text payloads only carry a status when published on a status topic ("online"). */
  normalizeText(text: string, topic: string): NormalizationResult {
    const result: NormalizationResult = {
      payloadDeviceId: null,
      payloadMessageId: null,
      payloadMessageType: null,
      deviceTimestamp: null,
      deviceStatus: null,
      readings: [],
      issues: [],
    };
    if (STATUS_KEYS.has(normKey(lastTopicLevel(topic))) && text.trim().length > 0 && text.length <= 64) {
      result.deviceStatus = normalizeStatus(text);
    }
    return result;
  }

  private collectReadings(items: Record<string, unknown>[], fallbackTs: Date | null, result: NormalizationResult): void {
    for (const item of items) {
      if (result.readings.length >= this.opts.maxReadings + 1) break;
      const r = this.extractReading(item, result.issues, { reportTimestampIssues: true });
      if (r && this.hasMetrics(r)) {
        r.recordedAt ??= fallbackTs;
        result.readings.push(r);
      }
    }
  }

  private emptyReading(): NormalizedReading {
    return {
      temperature: null,
      humidity: null,
      latitude: null,
      longitude: null,
      speed: null,
      batteryLevel: null,
      recordedAt: null,
      additionalData: {},
    };
  }

  private hasMetrics(r: NormalizedReading): boolean {
    return TELEMETRY_FIELDS.some((f) => r[f] !== null);
  }

  private assign(r: NormalizedReading, field: TelemetryField, value: number, path: string, issues: string[]): boolean {
    const check = validateTelemetryValue(field, value);
    if (!check.ok) {
      issues.push(`${path}: ${check.error}`);
      return false;
    }
    r[field] = check.value;
    return true;
  }

  /**
   * Extracts one reading from an object, searching nested containers breadth-first so that
   * top-level values win over nested ones. Returns null if nothing usable was found.
   */
  private extractReading(
    obj: Record<string, unknown>,
    issues: string[],
    opts: { skipKeys?: Set<string> | undefined; reportTimestampIssues: boolean },
  ): NormalizedReading | null {
    const { skipKeys } = opts;
    const reading = this.emptyReading();
    const consumed: string[][] = [];
    const queue: Array<{ node: Record<string, unknown>; path: string[] }> = [{ node: obj, path: [] }];

    while (queue.length) {
      const { node, path } = queue.shift()!;
      for (const [key, value] of Object.entries(node)) {
        const nk = normKey(key);
        const p = [...path, key];
        const pathStr = p.join('.');
        if (path.length === 0 && skipKeys?.has(nk) && Array.isArray(value)) continue;

        // GeoJSON point: { location: { type: "Point", coordinates: [lng, lat] } }
        if (GEO_KEYS.has(nk) && isPlainObject(value) && value['type'] === 'Point' && Array.isArray(value['coordinates'])) {
          const [lng, lat] = (value['coordinates'] as unknown[]).map(toFiniteNumber);
          if (lat != null && lng != null && reading.latitude === null && reading.longitude === null) {
            const okLat = this.assign(reading, 'latitude', lat, `${pathStr}.coordinates[1]`, issues);
            const okLng = this.assign(reading, 'longitude', lng, `${pathStr}.coordinates[0]`, issues);
            if (okLat && okLng) consumed.push(p);
            else {
              reading.latitude = null;
              reading.longitude = null;
            }
          }
          continue;
        }

        const field = ALIAS_TO_FIELD.get(nk);
        if (field) {
          if (reading[field] !== null) continue; // a shallower value already won
          let n = toFiniteNumber(value);
          let valuePath = p;
          if (n === null && isPlainObject(value)) {
            const vk = Object.keys(value).find((k) => VALUE_KEYS.includes(normKey(k)));
            if (vk) {
              n = toFiniteNumber(value[vk]);
              valuePath = [...p, vk];
            }
          }
          if (n !== null) {
            if (this.assign(reading, field, n, valuePath.join('.'), issues)) consumed.push(valuePath);
            continue;
          }
          if (isPlainObject(value)) {
            if (p.length < MAX_DEPTH && CONTAINER_KEYS.has(nk)) queue.push({ node: value, path: p });
            continue;
          }
          if (value !== null && value !== undefined) {
            issues.push(`${pathStr}: expected a number for ${field}, got ${describeValue(value)}`);
          }
          continue;
        }

        if (TIMESTAMP_KEYS.has(nk) && reading.recordedAt === null && path.length === 0) {
          const ts = this.parseTimestamp(value, pathStr, opts.reportTimestampIssues ? issues : []);
          if (ts) {
            reading.recordedAt = ts;
            consumed.push(p);
          }
          continue;
        }

        if (isPlainObject(value) && p.length < MAX_DEPTH && CONTAINER_KEYS.has(nk)) {
          queue.push({ node: value, path: p });
        }
      }
    }

    // A position needs both coordinates.
    if ((reading.latitude === null) !== (reading.longitude === null)) {
      issues.push(`incomplete GPS position: ${reading.latitude === null ? 'latitude' : 'longitude'} missing or invalid; position ignored`);
      const keep = reading.latitude === null ? 'longitude' : 'latitude';
      reading[keep] = null;
      // Do not consume the orphan coordinate so it stays visible in additionalData.
      for (let i = consumed.length - 1; i >= 0; i--) {
        const last = normKey(consumed[i]![consumed[i]!.length - 1]!);
        if (ALIAS_TO_FIELD.get(last) === keep) consumed.splice(i, 1);
      }
    }

    // Identity fields are stored in dedicated columns.
    for (const k of Object.keys(obj)) {
      const nk = normKey(k);
      if (this.deviceIdKeys.includes(nk) || this.messageIdKeys.includes(nk)) consumed.push([k]);
      if (skipKeys?.has(nk) && Array.isArray(obj[k])) consumed.push([k]);
    }
    reading.additionalData = withoutPaths(obj, consumed);
    return reading;
  }

  private findScalar(obj: Record<string, unknown>, keys: string[]): string | null {
    for (const [k, v] of Object.entries(obj)) {
      if (keys.includes(normKey(k)) && (typeof v === 'string' || typeof v === 'number') && String(v).trim() !== '') {
        return String(v).trim();
      }
    }
    return null;
  }

  /** Parses ISO-8601 strings and epoch seconds / milliseconds; rejects implausible values. */
  parseTimestamp(value: unknown, path: string, issues: string[]): Date | null {
    let ms: number | null = null;
    const n = toFiniteNumber(value);
    if (n !== null) {
      if (n <= 0) ms = null;
      else if (n < 1e11) ms = n * 1000; // seconds
      else if (n < 1e14) ms = n; // milliseconds
      else if (n < 1e17) ms = n / 1000; // microseconds
    } else if (typeof value === 'string' && value.trim()) {
      const parsed = Date.parse(value.trim());
      ms = Number.isNaN(parsed) ? null : parsed;
    }
    if (ms === null) {
      if (value !== null && value !== undefined) issues.push(`${path}: unrecognised timestamp ${describeValue(value)}`);
      return null;
    }
    const now = (this.opts.now?.() ?? new Date()).getTime();
    if (ms < MIN_TIMESTAMP_MS || ms > now + this.opts.maxClockSkewMs) {
      issues.push(`${path}: timestamp ${new Date(ms).toISOString()} is implausible and was ignored`);
      return null;
    }
    return new Date(Math.round(ms));
  }
}

export function normalizeStatus(raw: string): string {
  const v = raw.trim().toLowerCase();
  return STATUS_SYNONYMS[v] ?? v.slice(0, 32);
}

function describeValue(v: unknown): string {
  if (typeof v === 'string') return `string "${v.length > 40 ? `${v.slice(0, 40)}…` : v}"`;
  if (Array.isArray(v)) return 'array';
  return typeof v === 'object' ? 'object' : `${typeof v} ${String(v)}`;
}

/** Deep-copies obj without the given key paths, pruning objects left empty. */
function withoutPaths(obj: Record<string, unknown>, paths: string[][]): Record<string, unknown> {
  const clone = structuredClone(obj);
  for (const p of paths) {
    let node: unknown = clone;
    const parents: Array<[Record<string, unknown>, string]> = [];
    for (let i = 0; i < p.length - 1; i++) {
      if (!isPlainObject(node)) break;
      parents.push([node, p[i]!]);
      node = node[p[i]!];
    }
    if (isPlainObject(node)) delete node[p[p.length - 1]!];
    for (let i = parents.length - 1; i >= 0; i--) {
      const [parent, key] = parents[i]!;
      const child = parent[key];
      if (isPlainObject(child) && Object.keys(child).length === 0) delete parent[key];
    }
  }
  return clone;
}
