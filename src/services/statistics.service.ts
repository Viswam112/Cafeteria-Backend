import type { MessageRepository } from '../repositories/message.repository.js';
import type { DeviceService } from './device.service.js';
import type { MqttConnectionManager } from '../mqtt/mqtt.connection.js';
import type { Metrics } from '../metrics/metrics.js';
import type { IngestionService } from './ingestion.service.js';

/** Aggregated statistics, cached briefly so dashboards polling it do not load the database. */
export class StatisticsService {
  private cache: { at: number; value: Awaited<ReturnType<StatisticsService['compute']>> } | null = null;

  constructor(
    private readonly messages: MessageRepository,
    private readonly devices: DeviceService,
    private readonly mqtt: MqttConnectionManager,
    private readonly ingestion: IngestionService,
    private readonly metrics: Metrics,
    private readonly timezone: string,
    private readonly cacheMs = 5_000,
  ) {}

  async get() {
    const now = Date.now();
    if (!this.cache || now - this.cache.at > this.cacheMs) {
      this.cache = { at: now, value: await this.compute() };
    }
    const mqtt = this.mqtt.getStatus();
    const r = this.metrics.runtime;
    return {
      ...this.cache.value,
      mqtt: { connected: mqtt.connected, state: mqtt.state, reconnectCount: mqtt.reconnectCount, lastConnectedAt: mqtt.lastConnectedAt },
      runtime: {
        receivedSinceStart: r.received,
        persistedSinceStart: r.persisted,
        duplicatesSinceStart: r.duplicates,
        deadLetteredSinceStart: r.deadLettered,
        databaseErrorsSinceStart: r.dbErrors,
        queueDepth: this.ingestion.queueDepth,
        lastPersistedAt: r.lastPersistedAt?.toISOString() ?? null,
      },
      generatedAt: new Date(this.cache.at).toISOString(),
    };
  }

  private async compute() {
    const [m, d] = await Promise.all([this.messages.statistics(this.timezone), this.devices.counts()]);
    return {
      totalMessages: m.total,
      successfullyPersistedMessages: m.total,
      successfullyProcessedMessages: m.ok,
      failedMessages: m.failed,
      unauthorizedDeviceMessages: m.unauthorized,
      messagesByStatus: m.byStatus,
      messagesToday: m.today,
      todayTimezone: this.timezone,
      totalDevices: d.total,
      authorizedDevices: d.authorized,
      activeDevices: d.active,
      inactiveDevices: d.total - d.active,
      lastMessageReceivedAt: m.lastReceivedAt?.toISOString() ?? null,
    };
  }
}
