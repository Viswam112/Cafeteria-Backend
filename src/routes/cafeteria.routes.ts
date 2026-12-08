import { z } from 'zod';
import type { FastifyPluginAsyncZod } from 'fastify-type-provider-zod';
import type { AppServices } from '../app.js';
import { requireRole } from '../middleware/auth.middleware.js';
import { ApiError } from '../middleware/error.middleware.js';
import { HISTORY_INTERVALS, type HistoryInterval } from '../repositories/cafeteria.repository.js';
import { CafeteriaNameConflictError, HistoryRangeError, type CafeteriaDto } from '../services/cafeteria.service.js';
import { bearerSecurity, deviceIdParam } from './schemas.js';

const MAX_CONFIG_BYTES = 48 * 1024;
const sensorKey = z.string().trim().min(1).max(64).regex(/^[A-Za-z0-9_.-]+$/, 'letters, digits, "_", "." or "-" only');

const counterConfig = z.looseObject({
  id: z.string().max(128).optional(),
  name: z.string().trim().min(1).max(64),
  sensorKey: sensorKey.optional(),
});

const entranceConfig = z.looseObject({
  key: sensorKey,
  name: z.string().trim().max(64).optional(),
});

const configSchema = z
  .looseObject({
    counters: z
      .array(counterConfig)
      .max(50)
      .refine((cs) => new Set(cs.map((c) => c.name.toLowerCase())).size === cs.length, 'counter names must be unique')
      .optional(),
    entrances: z.array(entranceConfig).max(50).optional(),
    queueCapacity: z.number().int().min(1).max(10_000).optional(),
    entryGates: z.number().int().min(0).max(100).optional(),
    exitGates: z.number().int().min(0).max(100).optional(),
    layout: z.string().max(255).optional(),
  })
  .refine((c) => JSON.stringify(c).length <= MAX_CONFIG_BYTES, `config is too large (max ${MAX_CONFIG_BYTES / 1024} KB)`);

const cafeteriaFields = {
  name: z.string().trim().min(1).max(255),
  location: z.string().trim().max(255),
  totalSeats: z.number().int().min(0).max(1_000_000),
  deviceId: deviceIdParam.shape.deviceId.nullable(),
  config: configSchema,
};

const createBody = z.object({
  ...cafeteriaFields,
  location: cafeteriaFields.location.default(''),
  deviceId: cafeteriaFields.deviceId.optional(),
  config: configSchema.optional(),
});

const updateBody = z
  .object({
    name: cafeteriaFields.name.optional(),
    location: cafeteriaFields.location.optional(),
    totalSeats: cafeteriaFields.totalSeats.optional(),
    deviceId: cafeteriaFields.deviceId.optional(),
    config: configSchema.optional(),
  })
  .refine((b) => Object.keys(b).length > 0, 'at least one field is required');

const idParam = z.object({ id: z.uuid('invalid cafeteria id') });

const isoDate = z
  .string()
  .trim()
  .refine((v) => !Number.isNaN(Date.parse(v)), 'must be an ISO-8601 date-time')
  .transform((v) => new Date(v));

const historyQuery = z.object({
  start: isoDate.describe('Inclusive range start (ISO-8601, include the offset, e.g. 2026-12-07T08:00:00+05:30)'),
  end: isoDate.describe('Inclusive range end (ISO-8601)'),
  interval: z
    .enum(Object.keys(HISTORY_INTERVALS) as [HistoryInterval, ...HistoryInterval[]])
    .default('1h')
    .describe('Bucket size; hour and day buckets are aligned to STATS_TIMEZONE'),
});

export function cafeteriaRoutes(s: AppServices): FastifyPluginAsyncZod {
  return async (app) => {
    const load = async (id: string): Promise<CafeteriaDto> => {
      const cafeteria = await s.cafeterias.get(id);
      if (!cafeteria) throw new ApiError(404, 'NOT_FOUND', 'Cafeteria not found');
      return cafeteria;
    };

    const translate = (err: unknown): never => {
      if (err instanceof CafeteriaNameConflictError) throw new ApiError(409, 'ALREADY_EXISTS', err.message);
      if (err instanceof HistoryRangeError) throw new ApiError(400, 'INVALID_RANGE', err.message);
      throw err;
    };

    app.get(
      '/api/cafeterias',
      {
        preHandler: requireRole('viewer'),
        schema: { tags: ['cafeterias'], summary: 'All cafeterias with their latest occupancy', security: bearerSecurity },
      },
      async () => ({ data: await s.cafeterias.list() }),
    );

    app.post(
      '/api/cafeterias',
      {
        preHandler: requireRole('admin'),
        schema: { tags: ['cafeterias'], summary: 'Create a cafeteria (admin)', security: bearerSecurity, body: createBody },
      },
      async (req, reply) => {
        const created = await s.cafeterias.create(req.body, req.user.sub).catch(translate);
        req.log.info({ cafeteriaId: created.id, by: req.user.sub }, 'Cafeteria created');
        return reply.status(201).send({ data: created });
      },
    );

    app.get(
      '/api/cafeterias/:id',
      {
        preHandler: requireRole('viewer'),
        schema: { tags: ['cafeterias'], summary: 'One cafeteria', security: bearerSecurity, params: idParam },
      },
      async (req) => ({ data: await load(req.params.id) }),
    );

    app.patch(
      '/api/cafeterias/:id',
      {
        preHandler: requireRole('admin'),
        schema: { tags: ['cafeterias'], summary: 'Update a cafeteria (admin)', security: bearerSecurity, params: idParam, body: updateBody },
      },
      async (req) => {
        const updated = await s.cafeterias.update(req.params.id, req.body).catch(translate);
        if (!updated) throw new ApiError(404, 'NOT_FOUND', 'Cafeteria not found');
        req.log.info({ cafeteriaId: updated.id, by: req.user.sub }, 'Cafeteria updated');
        return { data: updated };
      },
    );

    app.delete(
      '/api/cafeterias/:id',
      {
        preHandler: requireRole('admin'),
        schema: { tags: ['cafeterias'], summary: 'Delete a cafeteria (admin). Sensor data is kept.', security: bearerSecurity, params: idParam },
      },
      async (req, reply) => {
        if (!(await s.cafeterias.delete(req.params.id))) throw new ApiError(404, 'NOT_FOUND', 'Cafeteria not found');
        req.log.info({ cafeteriaId: req.params.id, by: req.user.sub }, 'Cafeteria deleted');
        return reply.status(204).send();
      },
    );

    app.get(
      '/api/cafeterias/:id/live',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['cafeterias'],
          summary: 'Latest occupancy, counter queues/status and entrance totals',
          security: bearerSecurity,
          params: idParam,
        },
      },
      async (req) => ({ data: await s.cafeterias.live(await load(req.params.id)) }),
    );

    app.get(
      '/api/cafeterias/:id/occupancy/history',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['cafeterias'],
          summary: 'Total occupancy per time bucket (average, minimum, maximum, readings)',
          security: bearerSecurity,
          params: idParam,
          querystring: historyQuery,
        },
      },
      async (req) => ({ data: await s.cafeterias.occupancyHistory(await load(req.params.id), req.query).catch(translate) }),
    );

    app.get(
      '/api/cafeterias/:id/counters/history',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['cafeterias'],
          summary: 'Queue length of each food counter per time bucket (average, minimum, maximum)',
          security: bearerSecurity,
          params: idParam,
          querystring: historyQuery,
        },
      },
      async (req) => ({ data: await s.cafeterias.counterHistory(await load(req.params.id), req.query).catch(translate) }),
    );

    app.get(
      '/api/cafeterias/:id/entrances/history',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['cafeterias'],
          summary: 'People entering and leaving through each entrance per time bucket (from the cumulative sensor counters)',
          security: bearerSecurity,
          params: idParam,
          querystring: historyQuery,
        },
      },
      async (req) => ({ data: await s.cafeterias.entranceHistory(await load(req.params.id), req.query).catch(translate) }),
    );
  };
}
