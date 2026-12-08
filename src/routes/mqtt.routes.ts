import { z } from 'zod';
import type { FastifyPluginAsyncZod } from 'fastify-type-provider-zod';
import type { AppServices } from '../app.js';
import { requireRole } from '../middleware/auth.middleware.js';
import { ApiError } from '../middleware/error.middleware.js';
import { SubscriptionError } from '../services/subscription.service.js';
import { PROCESSING_STATUSES } from '../processors/message.processor.js';
import { assertDateRange, bearerSecurity, booleanQuery, dateRangeQuery, paginated, paginationQuery } from './schemas.js';

const messagesQuery = paginationQuery.extend(dateRangeQuery.shape).extend({
  deviceId: z.string().min(1).max(128).optional(),
  topic: z
    .string()
    .min(1)
    .max(1_024)
    .refine((t) => !t.includes('+') && (!t.includes('#') || t === '#' || (t.endsWith('/#') && t.indexOf('#') === t.length - 1)), {
      message: "topic must be an exact topic or a prefix ending in '/#'",
    })
    .optional(),
  processingStatus: z.enum(PROCESSING_STATUSES as [string, ...string[]]).optional(),
  includeRaw: booleanQuery.describe('Include raw_payload in list results (default false)'),
});

const subscriptionBody = z.object({
  topic: z.string().min(1).max(1_024),
  qos: z.union([z.literal(0), z.literal(1), z.literal(2)]).default(1),
});

export function mqttRoutes(s: AppServices): FastifyPluginAsyncZod {
  return async (app) => {
    app.get(
      '/api/mqtt/messages',
      {
        preHandler: requireRole('viewer'),
        schema: { tags: ['messages'], summary: 'List stored MQTT messages (newest first)', security: bearerSecurity, querystring: messagesQuery },
      },
      async (req) => {
        const q = req.query;
        const rangeError = assertDateRange(q);
        if (rangeError) throw new ApiError(400, 'VALIDATION_ERROR', rangeError);
        const { items, total } = await s.messages.list(q);
        return paginated(items, total, q.page, q.limit);
      },
    );

    app.get(
      '/api/mqtt/messages/:id',
      {
        preHandler: requireRole('viewer'),
        schema: { tags: ['messages'], summary: 'Get one message with its normalized telemetry', security: bearerSecurity, params: z.object({ id: z.uuid() }) },
      },
      async (req) => {
        const message = await s.messages.getById(req.params.id);
        if (!message) throw new ApiError(404, 'NOT_FOUND', 'Message not found');
        return { data: message };
      },
    );

    // ------------------------------------------------------------------ subscriptions
    app.get(
      '/api/mqtt/subscriptions',
      {
        preHandler: requireRole('viewer'),
        schema: { tags: ['subscriptions'], summary: 'List MQTT topic subscriptions and their state', security: bearerSecurity },
      },
      async () => ({ data: s.subscriptions.list() }),
    );

    app.post(
      '/api/mqtt/subscriptions',
      {
        preHandler: requireRole('admin'),
        schema: { tags: ['subscriptions'], summary: 'Add a runtime topic subscription (admin)', security: bearerSecurity, body: subscriptionBody },
      },
      async (req, reply) => {
        try {
          const sub = await s.subscriptions.add(req.body.topic, req.body.qos, req.user.sub);
          return reply.status(201).send({ data: sub });
        } catch (err) {
          if (err instanceof SubscriptionError) throw new ApiError(err.statusCode, err.code, err.message);
          throw err;
        }
      },
    );

    app.delete(
      '/api/mqtt/subscriptions',
      {
        preHandler: requireRole('admin'),
        schema: {
          tags: ['subscriptions'],
          summary: 'Remove a runtime topic subscription (admin). The topic is passed as a query parameter because it may contain "/", "+" and "#".',
          security: bearerSecurity,
          querystring: z.object({ topic: z.string().min(1).max(1_024) }),
        },
      },
      async (req, reply) => {
        try {
          await s.subscriptions.remove(req.query.topic);
          return reply.status(204).send();
        } catch (err) {
          if (err instanceof SubscriptionError) throw new ApiError(err.statusCode, err.code, err.message);
          throw err;
        }
      },
    );
  };
}
