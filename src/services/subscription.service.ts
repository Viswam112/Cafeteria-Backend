import type { PrismaClient } from '../generated/prisma/client.js';
import type { Logger } from '../utils/logger.js';
import type { MqttConnectionManager } from '../mqtt/mqtt.connection.js';
import { MqttSubscriber } from '../mqtt/mqtt.subscriber.js';
import type { QoS, TopicSubscription } from '../mqtt/mqtt.types.js';
import type { ConfiguredTopic } from '../config/mqtt.config.js';
import { validateTopicFilter } from '../utils/topic.js';
import { describeError, isTransientDbError, retry } from '../utils/retry.js';

export class SubscriptionError extends Error {
  constructor(
    message: string,
    readonly statusCode: number,
    readonly code: string,
  ) {
    super(message);
    this.name = 'SubscriptionError';
  }
}

/**
 * Maintains the set of MQTT topic subscriptions:
 *  - static topics from MQTT_TOPICS
 *  - dynamic topics stored in the mqtt_subscriptions table (added/removed at runtime by admins)
 * Subscriptions are (re)applied after every successful (re)connection, exactly once per topic.
 */
export class TopicSubscriptionService {
  private readonly subs = new Map<string, TopicSubscription>();
  /** Topics removed while disconnected; unsubscribed on the next connection (persistent sessions remember them). */
  private readonly pendingUnsubscribe = new Set<string>();
  private applyGeneration = 0;
  private readonly subscriber: MqttSubscriber;

  constructor(
    private readonly db: PrismaClient,
    private readonly connection: MqttConnectionManager,
    private readonly staticTopics: ConfiguredTopic[],
    private readonly allowedPrefixes: string[],
    private readonly logger: Logger,
  ) {
    this.subscriber = new MqttSubscriber(logger);
    for (const t of staticTopics) this.subs.set(t.topic, this.newEntry(t.topic, t.qos, 'env'));
    connection.on('connected', () => {
      void this.applyAll();
    });
    connection.on('disconnected', () => {
      for (const s of this.subs.values()) if (s.status === 'active') s.status = 'pending';
    });
  }

  /** Loads runtime subscriptions from the database (retrying while PostgreSQL is unavailable). */
  async loadFromDatabase(signal?: AbortSignal): Promise<void> {
    const { value: rows } = await retry(() => this.db.mqttSubscription.findMany({ where: { enabled: true } }), {
      baseMs: 1_000,
      maxMs: 30_000,
      isRetryable: isTransientDbError,
      signal,
      onRetry: (err, attempt, delayMs) =>
        this.logger.warn({ err: describeError(err), attempt, delayMs }, 'Cannot load topic subscriptions from database; retrying'),
    });
    for (const r of rows) {
      if (this.subs.has(r.topic)) continue;
      if (validateTopicFilter(r.topic)) {
        this.logger.error({ topic: r.topic }, 'Ignoring invalid topic filter stored in mqtt_subscriptions');
        continue;
      }
      this.subs.set(r.topic, this.newEntry(r.topic, r.qos as QoS, 'database'));
    }
    if (this.subs.size === 0) {
      this.logger.warn('No MQTT topics configured (MQTT_TOPICS is empty and no runtime subscriptions exist); no messages will be received');
    }
    if (this.connection.isConnected()) await this.applyAll();
  }

  list(): TopicSubscription[] {
    return [...this.subs.values()].map((s) => ({ ...s }));
  }

  /** Topic filters currently configured (used for device id extraction). */
  filters(): string[] {
    return [...this.subs.keys()];
  }

  /** Subscribes to every known topic. Safe to call concurrently: only the latest run applies results. */
  async applyAll(): Promise<void> {
    const client = this.connection.getClient();
    if (!client || !client.connected) return;
    const generation = ++this.applyGeneration;

    if (this.pendingUnsubscribe.size) {
      const topics = [...this.pendingUnsubscribe];
      this.pendingUnsubscribe.clear();
      await this.subscriber.unsubscribe(client, topics).catch((err) => {
        this.logger.warn({ err: describeError(err), topics }, 'Deferred unsubscribe failed');
      });
    }

    const entries = [...this.subs.values()];
    if (entries.length === 0) return;
    const results = await this.subscriber.subscribe(
      client,
      entries.map((e) => ({ topic: e.topic, qos: e.qos })),
    );
    if (generation !== this.applyGeneration) return; // superseded by a newer (re)connection
    for (const r of results) {
      const s = this.subs.get(r.topic);
      if (!s) continue;
      s.status = r.ok ? 'active' : 'failed';
      s.grantedQos = r.grantedQos;
      s.lastError = r.error;
      if (r.ok) s.subscribedAt = new Date().toISOString();
    }
  }

  /** Adds (and persists) a runtime subscription; subscribes immediately when connected. */
  async add(topic: string, qos: QoS, createdBy: string | null): Promise<TopicSubscription> {
    const err = validateTopicFilter(topic);
    if (err) throw new SubscriptionError(`Invalid topic filter: ${err}`, 400, 'INVALID_TOPIC');
    if (topic.startsWith('$')) throw new SubscriptionError('Subscribing to $-prefixed system topics is not allowed', 403, 'TOPIC_NOT_ALLOWED');
    if (this.allowedPrefixes.length && !this.allowedPrefixes.some((p) => topic.startsWith(p))) {
      throw new SubscriptionError('Topic is outside the allowed prefixes (MQTT_SUBSCRIPTION_ALLOWED_PREFIXES)', 403, 'TOPIC_NOT_ALLOWED');
    }
    const existing = this.subs.get(topic);
    if (existing?.source === 'env') throw new SubscriptionError('Topic is already configured in MQTT_TOPICS', 409, 'ALREADY_SUBSCRIBED');

    await this.db.mqttSubscription.upsert({
      where: { topic },
      create: { topic, qos, enabled: true, createdBy },
      update: { qos, enabled: true },
    });
    this.pendingUnsubscribe.delete(topic);
    const entry = existing ?? this.newEntry(topic, qos, 'database');
    entry.qos = qos;
    this.subs.set(topic, entry);
    this.logger.info({ topic, qos, createdBy }, 'Runtime subscription added');

    const client = this.connection.getClient();
    if (client?.connected) {
      const [r] = await this.subscriber.subscribe(client, [{ topic, qos }]);
      entry.status = r?.ok ? 'active' : 'failed';
      entry.grantedQos = r?.grantedQos ?? null;
      entry.lastError = r?.error ?? null;
      if (r?.ok) entry.subscribedAt = new Date().toISOString();
    }
    return { ...entry };
  }

  /** Removes a runtime subscription. Topics from MQTT_TOPICS can only be changed via configuration. */
  async remove(topic: string): Promise<void> {
    const existing = this.subs.get(topic);
    if (!existing) throw new SubscriptionError('Subscription not found', 404, 'NOT_FOUND');
    if (existing.source === 'env') {
      throw new SubscriptionError('Topics from MQTT_TOPICS cannot be removed at runtime; change the configuration instead', 409, 'STATIC_SUBSCRIPTION');
    }
    await this.db.mqttSubscription.deleteMany({ where: { topic } });
    this.subs.delete(topic);
    const client = this.connection.getClient();
    if (client?.connected) {
      await this.subscriber.unsubscribe(client, [topic]);
    } else {
      this.pendingUnsubscribe.add(topic);
    }
    this.logger.info({ topic }, 'Runtime subscription removed');
  }

  private newEntry(topic: string, qos: QoS, source: TopicSubscription['source']): TopicSubscription {
    return { topic, qos, source, status: 'pending', grantedQos: null, lastError: null, subscribedAt: null };
  }
}
