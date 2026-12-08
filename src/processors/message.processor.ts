import type { MessageEnvelope } from '../mqtt/mqtt.types.js';
import { parsePayload, type PayloadFormat } from './payload.parser.js';
import { TelemetryNormalizer } from './telemetry.normalizer.js';
import type { NormalizedReading } from './payload.validator.js';
import { compileDeviceIdPattern, extractWildcardLevel, lastTopicLevel, topicMatches, type DeviceIdPattern } from '../utils/topic.js';
import { sha256Hex } from '../utils/ids.js';

export type ProcessingStatus =
  | 'processed'
  | 'processed_with_warnings'
  | 'raw_only'
  | 'invalid_payload'
  | 'unauthorized_device'
  | 'unknown_device'
  | 'failed';

/** Statuses that count as failures in statistics. */
export const FAILED_STATUSES: ProcessingStatus[] = ['invalid_payload', 'failed'];
export const PROCESSING_STATUSES: ProcessingStatus[] = [
  'processed',
  'processed_with_warnings',
  'raw_only',
  'invalid_payload',
  'unauthorized_device',
  'unknown_device',
  'failed',
];

/** A message decoded and normalized, ready to be persisted. */
export interface PreparedMessage {
  envelope: MessageEnvelope;
  deviceId: string | null;
  payloadForStorage: unknown | null;
  rawPayload: string;
  rawEncoding: 'utf8' | 'base64';
  payloadFormat: PayloadFormat;
  payloadSize: number;
  messageType: string | null;
  deviceTimestamp: Date | null;
  deviceStatus: string | null;
  dedupKey: string | null;
  readings: NormalizedReading[];
  status: ProcessingStatus;
  issues: string[];
}

export interface MessageProcessorOptions {
  deviceIdTopicPatterns: string[];
  /** Exact topic -> fixed device id. */
  deviceIdTopicMap?: Record<string, string>;
  deviceIdPayloadFields: string[];
  deviceIdRegex: string;
  messageIdFields: string[];
  maxPayloadBytes: number;
  maxReadingsPerMessage: number;
  maxClockSkewSeconds: number;
  /** Current subscription filters, used to derive the device id from a '+' level. */
  getSubscriptionFilters: () => string[];
}

/**
 * Pure (no I/O) message processing: decode, parse, extract identity, normalize telemetry.
 * Never throws for bad input; problems are recorded in `issues` and `status`.
 */
export class MessageProcessor {
  private readonly patterns: DeviceIdPattern[];
  private readonly deviceIdRe: RegExp;
  private readonly normalizer: TelemetryNormalizer;

  constructor(private readonly opts: MessageProcessorOptions) {
    this.patterns = opts.deviceIdTopicPatterns.map(compileDeviceIdPattern);
    this.deviceIdRe = new RegExp(opts.deviceIdRegex);
    this.normalizer = new TelemetryNormalizer({
      deviceIdFields: opts.deviceIdPayloadFields,
      messageIdFields: opts.messageIdFields,
      maxReadings: opts.maxReadingsPerMessage,
      maxClockSkewMs: opts.maxClockSkewSeconds * 1000,
    });
  }

  isValidDeviceId(id: string): boolean {
    return this.deviceIdRe.test(id);
  }

  /** Device id from the topic: explicit {deviceId} patterns first, then the '+' level of a matching subscription. */
  deviceIdFromTopic(topic: string): string | null {
    const mapped = this.opts.deviceIdTopicMap?.[topic];
    if (mapped) return mapped;
    for (const p of this.patterns) {
      if (topicMatches(p.filter, topic)) return topic.split('/')[p.index] ?? null;
    }
    for (const filter of this.opts.getSubscriptionFilters()) {
      const v = extractWildcardLevel(filter, topic);
      if (v) return v;
    }
    return null;
  }

  prepare(envelope: MessageEnvelope): PreparedMessage {
    const parsed = parsePayload(envelope.payload, this.opts.maxPayloadBytes);
    const issues = [...parsed.issues];

    const normalization =
      parsed.format === 'json'
        ? this.normalizer.normalizeJson(parsed.json, envelope.topic)
        : parsed.format === 'text' && !parsed.malformedJson
          ? this.normalizer.normalizeText(parsed.raw, envelope.topic)
          : null;
    if (normalization) issues.push(...normalization.issues);

    // ---- device identity (topic is authoritative: broker ACLs can enforce it, payloads cannot)
    let deviceId: string | null = null;
    const topicId = this.deviceIdFromTopic(envelope.topic);
    const payloadId = normalization?.payloadDeviceId ?? null;
    for (const [source, candidate] of [
      ['topic', topicId],
      ['payload', payloadId],
    ] as const) {
      if (!candidate || deviceId) continue;
      if (this.isValidDeviceId(candidate)) deviceId = candidate;
      else issues.push(`invalid device id "${candidate.slice(0, 64)}" in ${source} ignored`);
    }
    if (topicId && payloadId && topicId !== payloadId && deviceId === topicId) {
      issues.push(`payload deviceId "${payloadId.slice(0, 64)}" differs from topic device id "${topicId}"; topic value used`);
    }

    const messageType = (normalization?.payloadMessageType ?? lastTopicLevel(envelope.topic)).slice(0, 128) || null;

    // ---- duplicate detection key, only when the device supplies a message identifier
    const msgId = normalization?.payloadMessageId ?? null;
    const dedupKey = msgId ? sha256Hex(`${deviceId ?? `topic:${envelope.topic}`}\u0000${msgId}`) : null;

    let status: ProcessingStatus;
    if (parsed.malformedJson) status = 'invalid_payload';
    else if (parsed.format !== 'json') status = 'raw_only';
    else status = 'processed';

    const readings = (normalization?.readings ?? []).map((r) => ({
      ...r,
      recordedAt: r.recordedAt ?? normalization?.deviceTimestamp ?? envelope.receivedAt,
    }));

    return {
      envelope,
      deviceId,
      payloadForStorage: parsed.format === 'json' ? (parsed.jsonForStorage ?? null) : null,
      rawPayload: parsed.raw,
      rawEncoding: parsed.rawEncoding,
      payloadFormat: parsed.format,
      payloadSize: parsed.sizeBytes,
      messageType,
      deviceTimestamp: normalization?.deviceTimestamp ?? null,
      deviceStatus: normalization?.deviceStatus ?? null,
      dedupKey,
      readings,
      status,
      issues,
    };
  }

  /**
   * Applies device authorization and computes the final status. Called once the device
   * registry has been consulted.
   */
  finalize(m: PreparedMessage, device: { known: boolean; authorized: boolean } | null): PreparedMessage {
    const issues = [...m.issues];
    let { status, readings } = m;
    if (m.deviceId && device && !device.authorized) {
      status = device.known ? 'unauthorized_device' : 'unknown_device';
      if (readings.length) issues.push(`telemetry not normalized: device "${m.deviceId}" is not authorized`);
      readings = [];
    } else if (!m.deviceId && readings.length) {
      issues.push('telemetry not normalized: no device id could be determined');
      readings = [];
    }
    if (status === 'processed' && issues.length) status = 'processed_with_warnings';
    return { ...m, status, readings, issues };
  }
}
