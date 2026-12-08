/**
 * Safe decoding of raw MQTT payloads. Never throws.
 *
 *  - empty payloads (e.g. retained-message deletions)       -> format "empty"
 *  - valid UTF-8 that parses as JSON (objects, arrays, numbers, booleans, strings)
 *                                                            -> format "json"
 *  - other valid UTF-8 text                                  -> format "text"
 *  - invalid UTF-8 or text containing NUL bytes              -> format "binary" (raw kept as base64)
 *
 * The raw payload is always preserved losslessly: `raw` + `rawEncoding` reproduce the exact bytes.
 */

export type PayloadFormat = 'json' | 'text' | 'binary' | 'empty';

export interface ParsedPayload {
  format: PayloadFormat;
  raw: string;
  rawEncoding: 'utf8' | 'base64';
  sizeBytes: number;
  /** Parsed JSON value (only when format === 'json'). */
  json?: unknown;
  /** JSON value made safe for PostgreSQL JSONB (NUL characters / lone surrogates removed). */
  jsonForStorage?: unknown;
  /** True when the payload looked like JSON but could not be parsed. */
  malformedJson: boolean;
  /** Human readable notes about decoding (malformed JSON, sanitization, size limits). */
  issues: string[];
}

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export function parsePayload(payload: Buffer, maxBytes: number): ParsedPayload {
  const sizeBytes = payload.length;
  const issues: string[] = [];
  if (sizeBytes === 0) {
    return { format: 'empty', raw: '', rawEncoding: 'utf8', sizeBytes, malformedJson: false, issues };
  }

  let text: string;
  try {
    text = utf8Decoder.decode(payload);
  } catch {
    return binary(payload, issues);
  }
  // PostgreSQL TEXT cannot hold NUL bytes; keep such payloads byte-exact as base64.
  if (text.includes('\u0000')) return binary(payload, issues);

  if (sizeBytes > maxBytes) {
    issues.push(`payload of ${sizeBytes} bytes exceeds MAX_PAYLOAD_BYTES (${maxBytes}); stored raw without JSON parsing`);
    return { format: 'text', raw: text, rawEncoding: 'utf8', sizeBytes, malformedJson: false, issues };
  }

  const candidate = text.replace(/^﻿/, '').trim();
  try {
    const json: unknown = JSON.parse(candidate);
    const { value, changed } = sanitizeForJsonb(json);
    if (changed) issues.push('JSON contained characters PostgreSQL JSONB cannot store (NUL / lone surrogates); they were removed in the parsed copy');
    return { format: 'json', raw: text, rawEncoding: 'utf8', sizeBytes, json, jsonForStorage: value, malformedJson: false, issues };
  } catch (err) {
    const looksLikeJson = /^[[{"]/.test(candidate);
    if (looksLikeJson) {
      issues.push(`malformed JSON: ${(err as Error).message}`);
      return { format: 'text', raw: text, rawEncoding: 'utf8', sizeBytes, malformedJson: true, issues };
    }
    return { format: 'text', raw: text, rawEncoding: 'utf8', sizeBytes, malformedJson: false, issues };
  }
}

function binary(payload: Buffer, issues: string[]): ParsedPayload {
  return {
    format: 'binary',
    raw: payload.toString('base64'),
    rawEncoding: 'base64',
    sizeBytes: payload.length,
    malformedJson: false,
    issues,
  };
}

/** Restores the original bytes from stored raw_payload / raw_encoding. */
export function rawToBuffer(raw: string, encoding: string): Buffer {
  return encoding === 'base64' ? Buffer.from(raw, 'base64') : Buffer.from(raw, 'utf8');
}

/** Removes NUL characters and lone UTF-16 surrogates, which PostgreSQL JSONB rejects. */
export function sanitizeForJsonb(input: unknown): { value: unknown; changed: boolean } {
  let changed = false;
  const fixString = (s: string): string => {
    let out = s;
    if (out.includes('\u0000')) {
      out = out.replaceAll('\u0000', '');
      changed = true;
    }
    if (!out.isWellFormed()) {
      out = out.toWellFormed();
      changed = true;
    }
    return out;
  };
  const walk = (v: unknown): unknown => {
    if (typeof v === 'string') return fixString(v);
    if (Array.isArray(v)) return v.map(walk);
    if (v && typeof v === 'object') {
      const out: Record<string, unknown> = {};
      for (const [k, val] of Object.entries(v as Record<string, unknown>)) out[fixString(k)] = walk(val);
      return out;
    }
    return v;
  };
  const value = walk(input);
  return { value, changed };
}
