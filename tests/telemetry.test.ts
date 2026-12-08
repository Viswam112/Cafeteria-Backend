import { describe, expect, it } from 'vitest';
import { parsePayload, rawToBuffer } from '../src/processors/payload.parser.js';
import { TelemetryNormalizer } from '../src/processors/telemetry.normalizer.js';
import { MessageProcessor } from '../src/processors/message.processor.js';
import type { MessageEnvelope } from '../src/mqtt/mqtt.types.js';
import { uuidv7 } from '../src/utils/ids.js';
import { topicMatches, validateTopicFilter } from '../src/utils/topic.js';

const normalizer = new TelemetryNormalizer({
  deviceIdFields: ['deviceId', 'device_id'],
  messageIdFields: ['messageId'],
  maxReadings: 100,
  maxClockSkewMs: 86_400_000,
});

function processor(filters = ['devices/+/telemetry', 'devices/+/status', 'sensors/#']) {
  return new MessageProcessor({
    deviceIdTopicPatterns: ['bms/cafeteria/{deviceId}/telemetry'],
    deviceIdPayloadFields: ['deviceId', 'device_id'],
    deviceIdRegex: '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$',
    messageIdFields: ['messageId'],
    maxPayloadBytes: 1_048_576,
    maxReadingsPerMessage: 100,
    maxClockSkewSeconds: 86_400,
    getSubscriptionFilters: () => filters,
  });
}

function envelope(topic: string, payload: string | Buffer): MessageEnvelope {
  return {
    id: uuidv7(),
    topic,
    payload: Buffer.isBuffer(payload) ? payload : Buffer.from(payload),
    qos: 1,
    retain: false,
    dup: false,
    receivedAt: new Date('2026-12-03T10:31:00Z'),
  };
}

describe('payload parser', () => {
  it('parses JSON objects', () => {
    const p = parsePayload(Buffer.from('{"a":1}'), 1000);
    expect(p.format).toBe('json');
    expect(p.json).toEqual({ a: 1 });
    expect(p.malformedJson).toBe(false);
  });

  it('treats numeric text as JSON number and plain words as text', () => {
    expect(parsePayload(Buffer.from('28.5'), 1000)).toMatchObject({ format: 'json', json: 28.5 });
    expect(parsePayload(Buffer.from('online'), 1000)).toMatchObject({ format: 'text', raw: 'online', malformedJson: false });
  });

  it('flags malformed JSON but keeps the raw text', () => {
    const p = parsePayload(Buffer.from('{"deviceId":"X", "temp": 2'), 1000);
    expect(p.format).toBe('text');
    expect(p.malformedJson).toBe(true);
    expect(p.raw).toBe('{"deviceId":"X", "temp": 2');
    expect(p.issues[0]).toMatch(/malformed JSON/);
  });

  it('stores binary payloads losslessly as base64', () => {
    const bytes = Buffer.from([0x00, 0xff, 0xfe, 0x10, 0x80]);
    const p = parsePayload(bytes, 1000);
    expect(p.format).toBe('binary');
    expect(p.rawEncoding).toBe('base64');
    expect(rawToBuffer(p.raw, p.rawEncoding).equals(bytes)).toBe(true);
  });

  it('handles empty payloads', () => {
    expect(parsePayload(Buffer.alloc(0), 1000)).toMatchObject({ format: 'empty', raw: '' });
  });

  it('sanitizes JSON that PostgreSQL JSONB cannot store, keeping raw intact', () => {
    const raw = '{"name":"a\\u0000b"}';
    const p = parsePayload(Buffer.from(raw), 1000);
    expect(p.format).toBe('json');
    expect(p.jsonForStorage).toEqual({ name: 'ab' });
    expect(p.raw).toBe(raw);
  });

  it('skips JSON parsing above the size limit', () => {
    const p = parsePayload(Buffer.from('{"a":1}'), 3);
    expect(p.format).toBe('text');
    expect(p.issues[0]).toMatch(/exceeds MAX_PAYLOAD_BYTES/);
  });
});

describe('telemetry normalizer', () => {
  it('normalizes GPS data', () => {
    const r = normalizer.normalizeJson(
      { deviceId: 'CAFE001', latitude: 17.385, longitude: 78.486, speed: 35.5, timestamp: '2026-12-03T10:30:00Z' },
      'devices/CAFE001/telemetry',
    );
    expect(r.payloadDeviceId).toBe('CAFE001');
    expect(r.deviceTimestamp?.toISOString()).toBe('2026-12-03T10:30:00.000Z');
    expect(r.readings).toHaveLength(1);
    expect(r.readings[0]).toMatchObject({ latitude: 17.385, longitude: 78.486, speed: 35.5 });
    expect(r.issues).toEqual([]);
  });

  it('normalizes sensor data and keeps unknown fields in additionalData', () => {
    const r = normalizer.normalizeJson({ deviceId: 'SENSOR001', temperature: 28.5, humidity: 65, battery: 92, firmware: '1.2.3' }, 'sensors/SENSOR001/data');
    expect(r.readings[0]).toMatchObject({ temperature: 28.5, humidity: 65, batteryLevel: 92 });
    expect(r.readings[0]!.additionalData).toEqual({ firmware: '1.2.3' });
  });

  it('extracts device status', () => {
    const r = normalizer.normalizeJson({ deviceId: 'DEVICE001', status: 'online', timestamp: '2026-12-03T10:35:00Z' }, 'devices/DEVICE001/status');
    expect(r.deviceStatus).toBe('online');
    expect(r.readings).toHaveLength(0);
  });

  it('reads nested objects, numeric strings, aliases and GeoJSON', () => {
    const r = normalizer.normalizeJson(
      {
        device_id: 'GW-7',
        data: { env: { temp: '21.5', rh: 40 }, battery: { level: 77, voltage: 3.9 } },
        location: { type: 'Point', coordinates: [78.5, 17.4] },
      },
      'gateway/GW-7/messages',
    );
    expect(r.payloadDeviceId).toBe('GW-7');
    expect(r.readings[0]).toMatchObject({ temperature: 21.5, humidity: 40, batteryLevel: 77, latitude: 17.4, longitude: 78.5 });
    expect(r.readings[0]!.additionalData).toEqual({ data: { battery: { voltage: 3.9 } } });
  });

  it('expands arrays of readings with their own timestamps', () => {
    const r = normalizer.normalizeJson(
      {
        deviceId: 'S9',
        readings: [
          { ts: 1_796_292_000, temperature: 20 },
          { ts: 1_796_292_060_000, temperature: 21 },
        ],
      },
      'sensors/S9/data',
    );
    expect(r.readings.map((x) => x.temperature)).toEqual([20, 21]);
    expect(r.readings[0]!.recordedAt?.getTime()).toBe(1_796_292_000_000);
    expect(r.readings[1]!.recordedAt?.getTime()).toBe(1_796_292_060_000);
  });

  it('maps scalar payloads using the topic name', () => {
    const r = normalizer.normalizeJson(23.4, 'sensors/S1/temperature');
    expect(r.readings[0]).toMatchObject({ temperature: 23.4 });
  });

  it('drops invalid telemetry values and reports them', () => {
    const r = normalizer.normalizeJson(
      { deviceId: 'BAD1', latitude: 123.4, longitude: 78.4, humidity: 140, temperature: 'hot', battery: 50 },
      'devices/BAD1/telemetry',
    );
    expect(r.readings[0]).toMatchObject({ latitude: null, longitude: null, humidity: null, temperature: null, batteryLevel: 50 });
    expect(r.issues.join('\n')).toMatch(/latitude=123.4 is out of range/);
    expect(r.issues.join('\n')).toMatch(/humidity=140/);
    expect(r.issues.join('\n')).toMatch(/expected a number for temperature/);
    expect(r.issues.join('\n')).toMatch(/incomplete GPS position/);
  });

  it('rejects implausible timestamps', () => {
    const r = normalizer.normalizeJson({ temperature: 1, timestamp: '1970-01-02T00:00:00Z' }, 't/x');
    expect(r.deviceTimestamp).toBeNull();
    expect(r.issues[0]).toMatch(/implausible/);
  });
});

describe('message processor', () => {
  it('derives the device id from the subscription wildcard', () => {
    const m = processor().prepare(envelope('devices/CAFE001/telemetry', '{"latitude":17.385,"longitude":78.486}'));
    expect(m.deviceId).toBe('CAFE001');
    expect(m.status).toBe('processed');
    expect(m.messageType).toBe('telemetry');
  });

  it('uses explicit {deviceId} topic patterns', () => {
    expect(processor().deviceIdFromTopic('bms/cafeteria/CAFE42/telemetry')).toBe('CAFE42');
  });

  it('falls back to the payload device id and flags mismatches', () => {
    const p = processor();
    expect(p.prepare(envelope('sensors/x/y', '{"deviceId":"SENSOR9","temperature":2}')).deviceId).toBe('SENSOR9');
    const mismatch = p.prepare(envelope('devices/CAFE001/telemetry', '{"deviceId":"CAFE999","speed":1}'));
    expect(mismatch.deviceId).toBe('CAFE001');
    expect(mismatch.issues.join()).toMatch(/differs from topic/);
  });

  it('marks malformed JSON as invalid_payload while keeping raw', () => {
    const m = processor().prepare(envelope('devices/D1/telemetry', '{"temp": '));
    expect(m.status).toBe('invalid_payload');
    expect(m.rawPayload).toBe('{"temp": ');
    expect(m.payloadForStorage).toBeNull();
  });

  it('marks text payloads raw_only and binary as base64', () => {
    expect(processor().prepare(envelope('devices/D1/status', 'online'))).toMatchObject({ status: 'raw_only', deviceStatus: 'online' });
    expect(processor().prepare(envelope('devices/D1/telemetry', Buffer.from([0, 1, 2])))).toMatchObject({ payloadFormat: 'binary', rawEncoding: 'base64' });
  });

  it('computes a dedup key only when a message id is present', () => {
    const p = processor();
    const a = p.prepare(envelope('devices/D1/telemetry', '{"messageId":"m-1","temperature":1}'));
    const b = p.prepare(envelope('devices/D1/telemetry', '{"messageId":"m-1","temperature":1}'));
    expect(a.dedupKey).toMatch(/^[0-9a-f]{64}$/);
    expect(a.dedupKey).toBe(b.dedupKey);
    expect(p.prepare(envelope('devices/D1/telemetry', '{"temperature":1}')).dedupKey).toBeNull();
  });

  it('drops telemetry for unauthorized devices', () => {
    const p = processor();
    const m = p.finalize(p.prepare(envelope('devices/D1/telemetry', '{"temperature":1}')), { known: true, authorized: false });
    expect(m.status).toBe('unauthorized_device');
    expect(m.readings).toHaveLength(0);
  });

  it('rejects invalid device ids', () => {
    const m = processor().prepare(envelope('sensors/a/b', '{"deviceId":"bad id with spaces","temperature":1}'));
    expect(m.deviceId).toBeNull();
    expect(m.issues.join()).toMatch(/invalid device id/);
  });
});

describe('topic utilities', () => {
  it('matches MQTT wildcards', () => {
    expect(topicMatches('devices/+/telemetry', 'devices/CAFE001/telemetry')).toBe(true);
    expect(topicMatches('devices/+/telemetry', 'devices/CAFE001/status')).toBe(false);
    expect(topicMatches('sensors/#', 'sensors/a/b/c')).toBe(true);
    expect(topicMatches('sensors/#', 'sensors')).toBe(true);
    expect(topicMatches('#', '$SYS/broker')).toBe(false);
  });

  it('validates topic filters', () => {
    expect(validateTopicFilter('devices/+/telemetry')).toBeNull();
    expect(validateTopicFilter('devices/#/x')).not.toBeNull();
    expect(validateTopicFilter('devices/a+/x')).not.toBeNull();
    expect(validateTopicFilter('')).not.toBeNull();
  });
});
