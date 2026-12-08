import type { FastifyPluginAsyncZod } from 'fastify-type-provider-zod';
import type { AppServices } from '../app.js';

/** Public health endpoints (no sensitive information: no credentials, no connection strings). */
export function healthRoutes(s: AppServices): FastifyPluginAsyncZod {
  return async (app) => {
    const snapshot = async () => {
      const dbUp = await s.database.ping();
      const mqtt = s.mqtt.getStatus();
      const ok = dbUp && mqtt.connected;
      return {
        status: ok ? 'ok' : 'degraded',
        mqtt: { connected: mqtt.connected, state: mqtt.state, lastConnectedAt: mqtt.lastConnectedAt, reconnectCount: mqtt.reconnectCount },
        database: { connected: dbUp },
        ingestion: { queueDepth: s.ingestion.queueDepth },
        uptimeSeconds: Math.round(process.uptime()),
        timestamp: new Date().toISOString(),
      };
    };

    app.get(
      '/api/health',
      { schema: { tags: ['health'], summary: 'Service, MQTT and PostgreSQL status (always 200 while the process is alive)' } },
      async () => snapshot(),
    );

    app.get(
      '/api/health/ready',
      { schema: { tags: ['health'], summary: 'Readiness probe: 200 when MQTT and PostgreSQL are both connected, otherwise 503' } },
      async (_req, reply) => {
        const h = await snapshot();
        return reply.status(h.status === 'ok' && s.isReady() ? 200 : 503).send(h);
      },
    );
  };
}
