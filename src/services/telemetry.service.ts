import type { Prisma } from '../generated/prisma/client.js';
import type { TelemetryQuery, TelemetryRepository } from '../repositories/telemetry.repository.js';
import type { PreparedMessage } from '../processors/message.processor.js';
import { uuidv7 } from '../utils/ids.js';

export class TelemetryService {
  constructor(private readonly repo: TelemetryRepository) {}

  /** Builds telemetry rows for a prepared (and finalized) message. */
  toRows(m: PreparedMessage): Prisma.DeviceTelemetryCreateManyInput[] {
    if (!m.deviceId) return [];
    return m.readings.map((r) => ({
      id: uuidv7(),
      deviceId: m.deviceId!,
      messageId: m.envelope.id,
      temperature: r.temperature,
      humidity: r.humidity,
      latitude: r.latitude,
      longitude: r.longitude,
      speed: r.speed,
      batteryLevel: r.batteryLevel,
      additionalData: r.additionalData as Prisma.InputJsonValue,
      recordedAt: r.recordedAt ?? m.envelope.receivedAt,
    }));
  }

  list(q: TelemetryQuery) {
    return this.repo.list(q);
  }

  latest(deviceId: string) {
    return this.repo.latestForDevice(deviceId);
  }

  lastKnownValues(deviceId: string) {
    return this.repo.lastKnownValues(deviceId);
  }
}
