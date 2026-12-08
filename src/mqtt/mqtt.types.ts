import type { IClientOptions } from 'mqtt';

export type QoS = 0 | 1 | 2;

/** A message exactly as received from the broker, before any processing. */
export interface MessageEnvelope {
  /** UUIDv7 assigned at reception; becomes mqtt_messages.id (idempotency key). */
  id: string;
  topic: string;
  payload: Buffer;
  qos: QoS;
  retain: boolean;
  dup: boolean;
  receivedAt: Date;
}

export type MqttConnectionState =
  | 'idle'
  | 'connecting'
  | 'connected'
  | 'reconnecting'
  | 'offline'
  | 'closing'
  | 'closed';

export interface MqttRuntimeConfig {
  url: string;
  /** Broker URL with credentials removed, safe to log/expose. */
  safeUrl: string;
  options: IClientOptions;
  clientId: string;
  baseReconnectPeriod: number;
  maxReconnectPeriod: number;
  connectTimeout: number;
  defaultQos: QoS;
}

export interface MqttStatus {
  state: MqttConnectionState;
  connected: boolean;
  broker: string;
  clientId: string;
  lastConnectedAt: string | null;
  lastDisconnectedAt: string | null;
  lastError: string | null;
  reconnectCount: number;
  authFailed: boolean;
}

export interface TopicSubscription {
  topic: string;
  qos: QoS;
  source: 'env' | 'database';
  status: 'pending' | 'active' | 'failed';
  grantedQos: number | null;
  lastError: string | null;
  subscribedAt: string | null;
}
