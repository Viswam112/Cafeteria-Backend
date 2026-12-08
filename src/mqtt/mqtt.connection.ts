import { EventEmitter } from 'node:events';
import type { IConnackPacket, IDisconnectPacket } from 'mqtt';
import type { Logger } from '../utils/logger.js';
import type { Metrics } from '../metrics/metrics.js';
import { computeBackoff } from '../utils/retry.js';
import {
  attachInboundSink,
  defaultMqttClientFactory,
  type InboundMessageSink,
  type MqttClient,
  type MqttClientFactory,
} from './mqtt.client.js';
import type { MqttConnectionState, MqttRuntimeConfig, MqttStatus } from './mqtt.types.js';

/** CONNACK return codes (v3.1.1) and reason codes (v5) meaning "bad credentials / not authorized". */
const AUTH_FAILURE_CODES = new Set([4, 5, 134, 135, 140]);
const UNAVAILABLE_CODES = new Set(['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENETUNREACH', 'ENOTFOUND', 'EAI_AGAIN']);

interface ConnectionEvents {
  connected: [connack: IConnackPacket];
  disconnected: [];
}

/**
 * Owns the single MQTT client of the process: connect, reconnect with exponential backoff,
 * status tracking and graceful close. Independent of the HTTP server.
 */
export class MqttConnectionManager extends EventEmitter<ConnectionEvents> {
  private client: MqttClient | null = null;
  private state: MqttConnectionState = 'idle';
  private reconnectAttempt = 0;
  private reconnectCount = 0;
  private lastConnectedAt: Date | null = null;
  private lastDisconnectedAt: Date | null = null;
  private lastError: string | null = null;
  private authFailed = false;
  private watchdog: NodeJS.Timeout | null = null;

  constructor(
    private readonly config: MqttRuntimeConfig,
    private readonly logger: Logger,
    private readonly metrics: Metrics,
    private readonly factory: MqttClientFactory = defaultMqttClientFactory,
  ) {
    super();
  }

  /** Starts the connection. Calling it again returns the existing client (no duplicate connections). */
  start(sink: InboundMessageSink): MqttClient {
    if (this.client) {
      this.logger.warn('MQTT connection already started; ignoring duplicate start request');
      return this.client;
    }
    this.state = 'connecting';
    const client = this.factory(this.config.url, { ...this.config.options });
    this.client = client;
    attachInboundSink(client, sink);
    this.wire(client);
    this.logger.info({ broker: this.config.safeUrl, clientId: this.config.clientId }, 'Connecting to MQTT broker');
    client.connect();
    this.watchdog = setTimeout(() => {
      if (!this.lastConnectedAt) {
        this.logger.warn(
          { broker: this.config.safeUrl, timeoutMs: this.config.connectTimeout },
          'MQTT broker not reachable within the connect timeout; continuing to retry in the background',
        );
      }
    }, this.config.connectTimeout);
    this.watchdog.unref();
    return client;
  }

  private wire(client: MqttClient): void {
    client.on('connect', (connack) => {
      this.state = 'connected';
      this.reconnectAttempt = 0;
      this.authFailed = false;
      this.lastError = null;
      this.lastConnectedAt = new Date();
      client.options.reconnectPeriod = this.config.baseReconnectPeriod;
      this.metrics.mqttConnected.set(1);
      this.logger.info(
        { broker: this.config.safeUrl, clientId: this.config.clientId, sessionPresent: connack.sessionPresent },
        'MQTT connection established',
      );
      this.emit('connected', connack);
    });

    client.on('reconnect', () => {
      this.state = 'reconnecting';
      this.reconnectAttempt++;
      this.reconnectCount++;
      this.metrics.mqttReconnects.inc();
      this.metrics.runtime.reconnects++;
      // Grow the delay used for the *next* attempt if this one fails as well.
      const next = this.authFailed
        ? this.config.maxReconnectPeriod
        : computeBackoff(this.reconnectAttempt + 1, this.config.baseReconnectPeriod, this.config.maxReconnectPeriod);
      client.options.reconnectPeriod = next;
      this.logger.info({ attempt: this.reconnectAttempt, nextDelayMs: next }, 'MQTT reconnecting');
    });

    client.on('close', () => {
      const wasConnected = this.state === 'connected';
      if (this.state !== 'closing' && this.state !== 'closed') this.state = 'offline';
      this.metrics.mqttConnected.set(0);
      if (wasConnected) {
        this.lastDisconnectedAt = new Date();
        this.logger.warn({ broker: this.config.safeUrl }, 'MQTT connection lost');
        this.emit('disconnected');
      }
    });

    client.on('offline', () => {
      if (this.state !== 'closing' && this.state !== 'closed') this.state = 'offline';
    });

    client.on('disconnect', (packet: IDisconnectPacket) => {
      this.logger.warn({ reasonCode: packet.reasonCode }, 'MQTT broker sent DISCONNECT');
    });

    client.on('error', (err: Error & { code?: string | number }) => {
      this.lastError = err.message;
      const code = err.code;
      if (typeof code === 'number' && AUTH_FAILURE_CODES.has(code)) {
        this.authFailed = true;
        client.options.reconnectPeriod = this.config.maxReconnectPeriod;
        this.logger.error(
          { code, broker: this.config.safeUrl },
          'MQTT authentication/authorization failed; check MQTT_USERNAME, MQTT_PASSWORD, MQTT_CLIENT_ID and broker ACLs',
        );
      } else if (typeof code === 'string' && UNAVAILABLE_CODES.has(code)) {
        this.logger.warn({ code, broker: this.config.safeUrl }, 'MQTT broker unavailable');
      } else {
        this.logger.error({ err, broker: this.config.safeUrl }, 'MQTT client error');
      }
    });

    client.on('end', () => {
      this.state = 'closed';
      this.metrics.mqttConnected.set(0);
      this.logger.info('MQTT client closed');
    });
  }

  getClient(): MqttClient | null {
    return this.client;
  }

  isConnected(): boolean {
    return this.client?.connected === true;
  }

  getStatus(): MqttStatus {
    return {
      state: this.state,
      connected: this.isConnected(),
      broker: this.config.safeUrl,
      clientId: this.config.clientId,
      lastConnectedAt: this.lastConnectedAt?.toISOString() ?? null,
      lastDisconnectedAt: this.lastDisconnectedAt?.toISOString() ?? null,
      lastError: this.lastError,
      reconnectCount: this.reconnectCount,
      authFailed: this.authFailed,
    };
  }

  /** Resolves when connected (or rejects after timeoutMs). */
  waitForConnection(timeoutMs: number): Promise<void> {
    if (this.isConnected()) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.off('connected', onConnected);
        reject(new Error(`MQTT not connected within ${timeoutMs} ms`));
      }, timeoutMs);
      const onConnected = () => {
        clearTimeout(timer);
        resolve();
      };
      this.once('connected', onConnected);
    });
  }

  /**
   * Graceful close: in-flight outgoing packets are flushed and a DISCONNECT is sent.
   * With a persistent session the broker keeps queueing messages for us while we are offline.
   */
  async stop(timeoutMs = 5_000): Promise<void> {
    if (this.watchdog) clearTimeout(this.watchdog);
    const client = this.client;
    if (!client || this.state === 'closed') return;
    this.state = 'closing';
    this.logger.info('Closing MQTT connection');
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        this.logger.warn('MQTT graceful close timed out; forcing close');
        client.end(true, () => resolve());
      }, timeoutMs);
      client.end(false, () => {
        clearTimeout(timer);
        resolve();
      });
    });
    this.state = 'closed';
    this.metrics.mqttConnected.set(0);
  }
}
