import type { FastifyInstance, FastifyRequest } from 'fastify';
import type { WebSocket } from 'ws';
import { z } from 'zod';
import type { Logger } from '../utils/logger.js';
import type { Metrics } from '../metrics/metrics.js';
import type { IngestionService, PersistedMessageEvent } from '../services/ingestion.service.js';
import { verifyToken, type TokenPayload } from '../middleware/auth.middleware.js';
import { ApiError } from '../middleware/error.middleware.js';
import { topicMatches, validateTopicFilter } from '../utils/topic.js';
import { uuidv7 } from '../utils/ids.js';

/**
 * Real-time stream of persisted MQTT messages.
 *
 * Connect:   ws(s)://host/ws?token=<JWT>    (or Authorization: Bearer <JWT>)
 * Client -> server:
 *   {"action":"subscribe","deviceIds":["CAFE001"],"topics":["devices/+/telemetry"]}
 *   {"action":"unsubscribe","deviceIds":["CAFE001"]}
 *   {"action":"ping"}
 * Server -> client:
 *   {"event":"connected","data":{...}}
 *   {"event":"subscribed","data":{"deviceIds":[...],"topics":[...]}}
 *   {"event":"mqtt_message","data":{...}}       (only after the PostgreSQL commit)
 *   {"event":"error","data":{"code":"...","message":"..."}}
 *
 * A client receives a message when it matches any subscribed device id or topic filter
 * (use topic "#" for everything). Non-admin clients only receive messages from authorized
 * devices. Events are dropped for clients that do not keep up (bounded send buffer); missed
 * data can always be fetched from the REST API.
 */

const deviceIdSchema = z.string().min(1).max(128);
const clientMessageSchema = z.discriminatedUnion('action', [
  z.object({
    action: z.literal('subscribe'),
    deviceIds: z.array(deviceIdSchema).max(1_000).optional(),
    topics: z.array(z.string().min(1).max(1_024)).max(1_000).optional(),
  }),
  z.object({
    action: z.literal('unsubscribe'),
    deviceIds: z.array(deviceIdSchema).max(1_000).optional(),
    topics: z.array(z.string().min(1).max(1_024)).max(1_000).optional(),
  }),
  z.object({ action: z.literal('ping') }),
]);

interface ClientState {
  id: string;
  user: TokenPayload;
  deviceIds: Set<string>;
  topics: Set<string>;
  alive: boolean;
}

export interface WebSocketHubOptions {
  maxClients: number;
  heartbeatMs: number;
  maxSubscriptions: number;
  maxBufferedBytes: number;
}

export class WebSocketHub {
  private readonly clients = new Map<WebSocket, ClientState>();
  private heartbeat: NodeJS.Timeout | null = null;
  private readonly onPersisted = (e: PersistedMessageEvent) => this.broadcast(e);

  constructor(
    private readonly ingestion: IngestionService,
    private readonly metrics: Metrics,
    private readonly logger: Logger,
    private readonly opts: WebSocketHubOptions,
  ) {
    ingestion.on('persisted', this.onPersisted);
  }

  get clientCount(): number {
    return this.clients.size;
  }

  register(app: FastifyInstance): void {
    app.get(
      '/ws',
      {
        websocket: true,
        schema: { hide: true },
        // Authenticate before the HTTP upgrade completes.
        preValidation: async (request: FastifyRequest) => {
          const token = extractToken(request);
          if (!token) throw new ApiError(401, 'UNAUTHORIZED', 'Missing token');
          try {
            (request as FastifyRequest & { wsUser?: TokenPayload }).wsUser = verifyToken(app, token);
          } catch {
            throw new ApiError(401, 'UNAUTHORIZED', 'Invalid or expired token');
          }
          const user = (request as FastifyRequest & { wsUser?: TokenPayload }).wsUser!;
          if (user.role === 'metrics') throw new ApiError(403, 'FORBIDDEN', 'Insufficient permissions');
          if (this.clients.size >= this.opts.maxClients) throw new ApiError(503, 'TOO_MANY_CLIENTS', 'WebSocket client limit reached');
        },
      },
      (socket, request) => {
        const user = (request as FastifyRequest & { wsUser?: TokenPayload }).wsUser!;
        this.onConnection(socket, user, request.ip);
      },
    );
    this.heartbeat = setInterval(() => this.checkHeartbeats(), this.opts.heartbeatMs);
    this.heartbeat.unref();
  }

  private onConnection(socket: WebSocket, user: TokenPayload, ip: string): void {
    const state: ClientState = { id: uuidv7(), user, deviceIds: new Set(), topics: new Set(), alive: true };
    this.clients.set(socket, state);
    this.metrics.wsClients.set(this.clients.size);
    this.logger.info({ clientId: state.id, sub: user.sub, role: user.role, ip }, 'WebSocket client connected');

    socket.on('pong', () => {
      state.alive = true;
    });
    socket.on('message', (raw, isBinary) => this.onClientMessage(socket, state, raw, isBinary));
    socket.on('close', () => {
      this.clients.delete(socket);
      this.metrics.wsClients.set(this.clients.size);
      this.logger.info({ clientId: state.id }, 'WebSocket client disconnected');
    });
    socket.on('error', (err) => this.logger.warn({ err, clientId: state.id }, 'WebSocket client error'));

    this.send(socket, { event: 'connected', data: { clientId: state.id, role: user.role } });
  }

  private onClientMessage(socket: WebSocket, state: ClientState, raw: unknown, isBinary: boolean): void {
    state.alive = true;
    if (isBinary) return this.sendError(socket, 'INVALID_MESSAGE', 'Binary messages are not supported');
    let parsed: z.infer<typeof clientMessageSchema>;
    try {
      const result = clientMessageSchema.safeParse(JSON.parse(String(raw)));
      if (!result.success) return this.sendError(socket, 'INVALID_MESSAGE', result.error.issues[0]?.message ?? 'Invalid message');
      parsed = result.data;
    } catch {
      return this.sendError(socket, 'INVALID_MESSAGE', 'Messages must be JSON');
    }

    if (parsed.action === 'ping') return this.send(socket, { event: 'pong', data: { at: new Date().toISOString() } });

    const topics = parsed.topics ?? [];
    for (const t of topics) {
      const err = validateTopicFilter(t);
      if (err) return this.sendError(socket, 'INVALID_TOPIC', `${t}: ${err}`);
    }
    if (parsed.action === 'subscribe') {
      const total = state.deviceIds.size + state.topics.size + (parsed.deviceIds?.length ?? 0) + topics.length;
      if (total > this.opts.maxSubscriptions) {
        return this.sendError(socket, 'TOO_MANY_SUBSCRIPTIONS', `At most ${this.opts.maxSubscriptions} subscriptions per connection`);
      }
      for (const d of parsed.deviceIds ?? []) state.deviceIds.add(d);
      for (const t of topics) state.topics.add(t);
    } else {
      for (const d of parsed.deviceIds ?? []) state.deviceIds.delete(d);
      for (const t of topics) state.topics.delete(t);
    }
    this.send(socket, { event: 'subscribed', data: { deviceIds: [...state.deviceIds], topics: [...state.topics] } });
  }

  private broadcast(e: PersistedMessageEvent): void {
    if (this.clients.size === 0) return;
    let message: string | null = null;
    for (const [socket, state] of this.clients) {
      if (state.user.role !== 'admin' && !e.deviceAuthorized) continue;
      const wanted = (e.deviceId !== null && state.deviceIds.has(e.deviceId)) || [...state.topics].some((f) => topicMatches(f, e.topic));
      if (!wanted) continue;
      if (socket.bufferedAmount > this.opts.maxBufferedBytes) {
        this.metrics.wsEventsDropped.inc();
        continue;
      }
      message ??= JSON.stringify({ event: 'mqtt_message', data: toClientEvent(e) });
      socket.send(message);
      this.metrics.wsEventsSent.inc();
    }
  }

  private checkHeartbeats(): void {
    for (const [socket, state] of this.clients) {
      if (!state.alive) {
        this.logger.info({ clientId: state.id }, 'WebSocket client unresponsive; terminating');
        socket.terminate();
        continue;
      }
      state.alive = false;
      try {
        socket.ping();
      } catch {
        socket.terminate();
      }
    }
  }

  private send(socket: WebSocket, msg: unknown): void {
    if (socket.readyState === socket.OPEN) socket.send(JSON.stringify(msg));
  }

  private sendError(socket: WebSocket, code: string, message: string): void {
    this.send(socket, { event: 'error', data: { code, message } });
  }

  close(): void {
    this.ingestion.off('persisted', this.onPersisted);
    if (this.heartbeat) clearInterval(this.heartbeat);
    for (const socket of this.clients.keys()) socket.close(1001, 'Server shutting down');
    this.clients.clear();
    this.metrics.wsClients.set(0);
  }
}

function extractToken(request: FastifyRequest): string | null {
  const auth = request.headers.authorization;
  if (auth?.startsWith('Bearer ')) return auth.slice(7).trim();
  const q = (request.query as Record<string, unknown> | undefined)?.['token'];
  return typeof q === 'string' && q.length > 0 ? q : null;
}

/** Event shape sent to clients: identity + flattened normalized values + original payload. */
function toClientEvent(e: PersistedMessageEvent) {
  const first = e.telemetry[0];
  const metrics: Record<string, number> = {};
  if (first) {
    for (const k of ['temperature', 'humidity', 'latitude', 'longitude', 'speed', 'batteryLevel'] as const) {
      const v = first[k];
      if (v !== null) metrics[k] = v;
    }
  }
  return {
    messageId: e.messageId,
    deviceId: e.deviceId,
    topic: e.topic,
    messageType: e.messageType,
    processingStatus: e.processingStatus,
    ...metrics,
    receivedAt: e.receivedAt,
    deviceTimestamp: e.deviceTimestamp,
    telemetry: e.telemetry,
    payload: e.payload,
  };
}
