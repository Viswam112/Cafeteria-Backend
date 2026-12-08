import type { Logger } from '../utils/logger.js';
import type { DeviceQuery, DeviceRepository } from '../repositories/device.repository.js';

export type DeviceRegistrationMode = 'auto' | 'manual' | 'strict';

export interface DeviceAccess {
  /** A row exists in the devices table. */
  known: boolean;
  authorized: boolean;
}

interface CacheEntry extends DeviceAccess {
  expiresAt: number;
}

/**
 * Device registry and authorization.
 *  - auto:   unknown devices are registered and authorized
 *  - manual: unknown devices are registered as "discovered" (not authorized) until approved
 *  - strict: unknown devices are not registered; only API-registered devices are accepted
 * Explicitly blocked devices (authorized=false) stay blocked in every mode.
 */
export class DeviceService {
  private readonly cache = new Map<string, CacheEntry>();
  private sweeper: NodeJS.Timeout | null = null;

  constructor(
    private readonly repo: DeviceRepository,
    private readonly mode: DeviceRegistrationMode,
    private readonly offlineAfterSeconds: number,
    private readonly logger: Logger,
    private readonly cacheTtlMs = 30_000,
    private readonly maxCacheEntries = 100_000,
  ) {}

  /** Returns access info for each device id, registering unknown devices according to the mode. */
  async resolveForIngestion(deviceIds: string[]): Promise<Map<string, DeviceAccess>> {
    const now = Date.now();
    const result = new Map<string, DeviceAccess>();
    const missing: string[] = [];
    for (const id of new Set(deviceIds)) {
      const c = this.cache.get(id);
      if (c && c.expiresAt > now) result.set(id, { known: c.known, authorized: c.authorized });
      else missing.push(id);
    }
    if (missing.length === 0) return result;

    if (this.mode !== 'strict') {
      await this.repo.registerDiscovered(missing, this.mode === 'auto');
    }
    const rows = await this.repo.findManyByDeviceIds(missing);
    const byId = new Map(rows.map((r) => [r.deviceId, r]));
    if (this.cache.size + missing.length > this.maxCacheEntries) this.cache.clear();
    for (const id of missing) {
      const row = byId.get(id);
      const access: DeviceAccess = { known: !!row, authorized: row?.authorized ?? false };
      result.set(id, access);
      this.cache.set(id, { ...access, expiresAt: now + this.cacheTtlMs });
      if (row && !row.authorized && this.mode !== 'auto') {
        this.logger.debug({ deviceId: id }, 'Message from device that is not authorized');
      }
    }
    return result;
  }

  invalidate(deviceId?: string): void {
    if (deviceId) this.cache.delete(deviceId);
    else this.cache.clear();
  }

  list(q: DeviceQuery) {
    return this.repo.list(q);
  }

  get(deviceId: string) {
    return this.repo.findByDeviceId(deviceId);
  }

  async register(input: Parameters<DeviceRepository['create']>[0]) {
    const device = await this.repo.create(input);
    this.invalidate(input.deviceId);
    return device;
  }

  async update(deviceId: string, input: Parameters<DeviceRepository['update']>[1]) {
    const device = await this.repo.update(deviceId, input);
    this.invalidate(deviceId);
    return device;
  }

  counts() {
    return this.repo.counts(new Date(Date.now() - this.offlineAfterSeconds * 1000));
  }

  /** Periodically marks devices offline when they have been silent for DEVICE_OFFLINE_AFTER_SECONDS. */
  startOfflineSweeper(intervalMs = 60_000): void {
    if (this.sweeper) return;
    const run = async () => {
      try {
        const n = await this.repo.markStaleOffline(new Date(Date.now() - this.offlineAfterSeconds * 1000));
        if (n > 0) this.logger.info({ devices: n }, 'Marked silent devices offline');
      } catch (err) {
        this.logger.warn({ err }, 'Offline sweeper failed; will retry');
      }
    };
    this.sweeper = setInterval(run, intervalMs);
    this.sweeper.unref();
  }

  stopOfflineSweeper(): void {
    if (this.sweeper) clearInterval(this.sweeper);
    this.sweeper = null;
  }
}
