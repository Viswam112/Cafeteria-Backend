import type { FastifyPluginAsyncZod } from 'fastify-type-provider-zod';
import type { AppServices } from '../app.js';
import { requireRole } from '../middleware/auth.middleware.js';
import { bearerSecurity } from './schemas.js';

export function statisticsRoutes(s: AppServices): FastifyPluginAsyncZod {
  return async (app) => {
    app.get(
      '/api/mqtt/statistics',
      {
        preHandler: requireRole('viewer'),
        schema: { tags: ['statistics'], summary: 'Message, device and connection statistics', security: bearerSecurity },
      },
      async () => ({ data: await s.statistics.get() }),
    );

    app.get(
      '/api/metrics',
      {
        preHandler: requireRole('metrics'),
        schema: { tags: ['statistics'], summary: 'Prometheus metrics (role "metrics" or "admin")', security: bearerSecurity },
      },
      async (_req, reply) => {
        reply.header('content-type', s.metrics.registry.contentType);
        return s.metrics.registry.metrics();
      },
    );
  };
}
