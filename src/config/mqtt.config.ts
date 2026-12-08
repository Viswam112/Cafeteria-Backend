import { readFileSync } from 'node:fs';
import { hostname } from 'node:os';
import { isIP } from 'node:net';
import type { IClientOptions } from 'mqtt';
import type { Env } from './env.js';
import type { MqttRuntimeConfig, QoS } from '../mqtt/mqtt.types.js';
import { sanitizeUrl } from '../utils/logger.js';
import { validateTopicFilter } from '../utils/topic.js';

export interface ConfiguredTopic {
  topic: string;
  qos: QoS;
}

/** Parses MQTT_TOPICS entries ("filter" or "filter:qos"). */
export function parseTopicList(entries: string[], defaultQos: QoS): ConfiguredTopic[] {
  const out = new Map<string, ConfiguredTopic>();
  for (const entry of entries) {
    const m = /^(.*):([012])$/.exec(entry);
    const topic = (m ? m[1]! : entry).trim();
    const qos = (m ? Number(m[2]) : defaultQos) as QoS;
    const err = validateTopicFilter(topic);
    if (err) throw new Error(`MQTT_TOPICS entry "${entry}" is invalid: ${err}`);
    out.set(topic, { topic, qos });
  }
  return [...out.values()];
}

function isLocalHost(host: string): boolean {
  const h = host.replace(/^\[|\]$/g, '').toLowerCase();
  if (h === 'localhost' || h.endsWith('.localhost') || h === '::1') return true;
  if (isIP(h) === 4) {
    const [a, b] = h.split('.').map(Number) as [number, number];
    return a === 127 || a === 10 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168);
  }
  return false;
}

export interface MqttSecurityAssessment {
  encrypted: boolean;
  local: boolean;
}

/**
 * Builds the mqtt.js connection configuration from the environment. Throws for insecure
 * production configurations (plain-text connection to a non-local broker) unless
 * MQTT_ALLOW_INSECURE=true.
 */
export function buildMqttConfig(env: Env): MqttRuntimeConfig & { security: MqttSecurityAssessment; warnings: string[] } {
  const warnings: string[] = [];
  const url = new URL(env.MQTT_BROKER_URL);
  if (env.MQTT_PROTOCOL) url.protocol = `${env.MQTT_PROTOCOL}:`;
  if (env.MQTT_PORT) url.port = String(env.MQTT_PORT);

  // Credentials embedded in the URL are moved into options so they are never logged.
  const urlUser = url.username ? decodeURIComponent(url.username) : undefined;
  const urlPass = url.password ? decodeURIComponent(url.password) : undefined;
  url.username = '';
  url.password = '';

  const protocol = url.protocol.replace(':', '');
  const encrypted = protocol === 'mqtts' || protocol === 'wss';
  const local = isLocalHost(url.hostname);
  if (!encrypted && !local) {
    const msg = `MQTT connection to non-local broker ${url.hostname} is not encrypted; use mqtts:// or wss://`;
    if (env.NODE_ENV === 'production' && !env.MQTT_ALLOW_INSECURE) {
      throw new Error(`${msg} (or set MQTT_ALLOW_INSECURE=true to accept the risk)`);
    }
    warnings.push(msg);
  }

  const clientId = env.MQTT_CLIENT_ID ?? `mqtt-pg-${hostname().toLowerCase().replace(/[^a-z0-9-]/g, '')}`.slice(0, 64);
  if (!env.MQTT_CLIENT_ID) {
    warnings.push(
      `MQTT_CLIENT_ID not set; using "${clientId}". Set an explicit, unique id per instance (required for reliable persistent sessions).`,
    );
  }

  const options: IClientOptions = {
    clientId,
    username: env.MQTT_USERNAME ?? urlUser,
    password: env.MQTT_PASSWORD ?? urlPass,
    protocolVersion: env.MQTT_PROTOCOL_VERSION,
    keepalive: env.MQTT_KEEPALIVE,
    clean: env.MQTT_CLEAN,
    reconnectPeriod: env.MQTT_RECONNECT_PERIOD,
    connectTimeout: env.MQTT_CONNECT_TIMEOUT,
    // Subscriptions are re-applied by TopicSubscriptionService on every connect; letting
    // mqtt.js also resubscribe would register them twice.
    resubscribe: false,
    // Messages are acknowledged by our handler only once durably accepted.
    manualConnect: true,
    // Keep retrying (with backoff) after a refused CONNACK, e.g. an auth failure caused by a
    // credential rotation on the broker, instead of giving up permanently.
    reconnectOnConnackError: true,
    rejectUnauthorized: env.MQTT_REJECT_UNAUTHORIZED,
    queueQoSZero: false,
  };
  if (env.MQTT_PROTOCOL_VERSION === 5 && !env.MQTT_CLEAN) {
    options.properties = { sessionExpiryInterval: env.MQTT_SESSION_EXPIRY_SECONDS };
  }
  if (env.MQTT_CA_FILE) options.ca = readFileSync(env.MQTT_CA_FILE);
  if (env.MQTT_CERT_FILE && env.MQTT_KEY_FILE) {
    options.cert = readFileSync(env.MQTT_CERT_FILE);
    options.key = readFileSync(env.MQTT_KEY_FILE);
  }
  if (encrypted && !env.MQTT_REJECT_UNAUTHORIZED) {
    warnings.push('MQTT_REJECT_UNAUTHORIZED=false: broker TLS certificate is NOT verified');
  }
  if (env.MQTT_CLEAN && env.MQTT_QOS > 0) {
    warnings.push('MQTT_CLEAN=true: the broker will not queue messages while this service is offline');
  }

  const urlString = url.toString();
  return {
    url: urlString,
    safeUrl: sanitizeUrl(urlString),
    options,
    clientId,
    baseReconnectPeriod: env.MQTT_RECONNECT_PERIOD,
    maxReconnectPeriod: env.MQTT_RECONNECT_MAX_PERIOD,
    connectTimeout: env.MQTT_CONNECT_TIMEOUT,
    defaultQos: env.MQTT_QOS,
    security: { encrypted, local },
    warnings,
  };
}
