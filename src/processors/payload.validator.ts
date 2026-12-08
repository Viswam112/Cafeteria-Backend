import { z } from 'zod';

/**
 * Validation rules for normalized telemetry values. Values outside these ranges are dropped
 * from the normalized columns (and reported in processing_error); the original payload is
 * always kept in mqtt_messages.payload / raw_payload.
 */
export const telemetryFieldSchemas = {
  temperature: z.number().finite().min(-273.15).max(2_000),
  humidity: z.number().finite().min(0).max(100),
  latitude: z.number().finite().min(-90).max(90),
  longitude: z.number().finite().min(-180).max(180),
  speed: z.number().finite().min(0).max(10_000),
  batteryLevel: z.number().finite().min(0).max(100),
} as const;

export type TelemetryField = keyof typeof telemetryFieldSchemas;
export const TELEMETRY_FIELDS = Object.keys(telemetryFieldSchemas) as TelemetryField[];

export const normalizedReadingSchema = z.object({
  temperature: telemetryFieldSchemas.temperature.nullable(),
  humidity: telemetryFieldSchemas.humidity.nullable(),
  latitude: telemetryFieldSchemas.latitude.nullable(),
  longitude: telemetryFieldSchemas.longitude.nullable(),
  speed: telemetryFieldSchemas.speed.nullable(),
  batteryLevel: telemetryFieldSchemas.batteryLevel.nullable(),
  recordedAt: z.date().nullable(),
  additionalData: z.record(z.string(), z.unknown()),
});

export type NormalizedReading = z.infer<typeof normalizedReadingSchema>;

/** Validates one telemetry value; returns the number or an error message. */
export function validateTelemetryValue(field: TelemetryField, value: number): { ok: true; value: number } | { ok: false; error: string } {
  const result = telemetryFieldSchemas[field].safeParse(value);
  if (result.success) return { ok: true, value: result.data };
  return { ok: false, error: `${field}=${value} is out of range (${result.error.issues[0]?.message ?? 'invalid'})` };
}

/** Accepts finite numbers and plain numeric strings ("28.5"); rejects everything else. */
export function toFiniteNumber(value: unknown): number | null {
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'string') {
    const s = value.trim();
    if (!/^[-+]?(\d+(\.\d*)?|\.\d+)([eE][-+]?\d+)?$/.test(s)) return null;
    const n = Number(s);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

export function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}
