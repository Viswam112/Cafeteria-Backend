import type { MqttClient } from 'mqtt';
import type { Logger } from '../utils/logger.js';
import type { QoS } from './mqtt.types.js';

export interface SubscribeResult {
  topic: string;
  ok: boolean;
  grantedQos: number | null;
  error: string | null;
}

/** Low-level subscribe/unsubscribe with logging of granted QoS and broker refusals. */
export class MqttSubscriber {
  constructor(private readonly logger: Logger) {}

  async subscribe(client: MqttClient, topics: Array<{ topic: string; qos: QoS }>): Promise<SubscribeResult[]> {
    if (topics.length === 0) return [];
    const map = Object.fromEntries(topics.map((t) => [t.topic, { qos: t.qos }]));
    try {
      const granted = await client.subscribeAsync(map);
      const byTopic = new Map(granted.map((g) => [g.topic, g.qos]));
      return topics.map((t) => {
        const q = byTopic.get(t.topic);
        // 128 (v3.1.1) or reason codes >= 0x80 (v5) mean the broker refused the subscription.
        if (q === undefined || q >= 0x80) {
          const error = q === undefined ? 'no SUBACK entry' : `broker refused subscription (code ${q})`;
          this.logger.error({ topic: t.topic, code: q }, 'MQTT subscription failed');
          return { topic: t.topic, ok: false, grantedQos: q ?? null, error };
        }
        if (q < t.qos) this.logger.warn({ topic: t.topic, requestedQos: t.qos, grantedQos: q }, 'Broker granted a lower QoS than requested');
        this.logger.info({ topic: t.topic, qos: q }, 'MQTT subscription active');
        return { topic: t.topic, ok: true, grantedQos: q, error: null };
      });
    } catch (err) {
      const message = (err as Error).message;
      this.logger.error({ err: message, topics: topics.map((t) => t.topic) }, 'MQTT subscribe request failed');
      return topics.map((t) => ({ topic: t.topic, ok: false, grantedQos: null, error: message }));
    }
  }

  async unsubscribe(client: MqttClient, topics: string[]): Promise<void> {
    if (topics.length === 0) return;
    await client.unsubscribeAsync(topics);
    this.logger.info({ topics }, 'MQTT unsubscribed');
  }
}
