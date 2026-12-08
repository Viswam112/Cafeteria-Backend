import { z } from 'zod';
import type { FastifyPluginAsyncZod } from 'fastify-type-provider-zod';
import type { FastifyRequest } from 'fastify';
import type { AppServices } from '../app.js';
import { requireRole } from '../middleware/auth.middleware.js';
import { ApiError } from '../middleware/error.middleware.js';
import { PROCESSING_STATUSES } from '../processors/message.processor.js';
import { assertDateRange, bearerSecurity, booleanQuery, dateRangeQuery, deviceIdParam, paginated, paginationQuery } from './schemas.js';

const metadataSchema = z.record(z.string(), z.unknown()).refine((m) => JSON.stringify(m).length <= 16_384, 'metadata is too large (max 16 KB)');

const createDeviceBody = z.object({
  deviceId: deviceIdParam.shape.deviceId,
  deviceName: z.string().min(1).max(255).nullish(),
  deviceType: z.string().min(1).max(128).nullish(),
  authorized: z.boolean().default(true),
  metadata: metadataSchema.optional(),
});

const updateDeviceBody = z
  .object({
    deviceName: z.string().min(1).max(255).nullable().optional(),
    deviceType: z.string().min(1).max(128).nullable().optional(),
    authorized: z.boolean().optional(),
    metadata: metadataSchema.optional(),
  })
  .refine((b) => Object.keys(b).length > 0, 'at least one field is required');

export function deviceRoutes(s: AppServices): FastifyPluginAsyncZod {
  return async (app) => {
    const isAdmin = (req: FastifyRequest) => req.user?.role === 'admin';

    /** Loads a device the caller may see (non-admins only see authorized devices). */
    const loadVisibleDevice = async (req: FastifyRequest, deviceId: string) => {
      const device = await s.devices.get(deviceId);
      if (!device || (!device.authorized && !isAdmin(req))) throw new ApiError(404, 'NOT_FOUND', 'Device not found');
      return device;
    };

    app.get(
      '/api/devices',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['devices'],
          summary: 'List devices. Viewers see authorized devices only; admins see all and may filter by "authorized".',
          security: bearerSecurity,
          querystring: paginationQuery.extend({
            authorized: booleanQuery,
            connectionStatus: z.string().min(1).max(32).optional(),
            search: z.string().min(1).max(128).optional(),
          }),
        },
      },
      async (req) => {
        const q = req.query;
        const authorized = isAdmin(req) ? q.authorized : true;
        const { items, total } = await s.devices.list({ ...q, authorized });
        return paginated(items, total, q.page, q.limit);
      },
    );

    app.post(
      '/api/devices',
      {
        preHandler: requireRole('admin'),
        schema: { tags: ['devices'], summary: 'Register a device (admin)', security: bearerSecurity, body: createDeviceBody },
      },
      async (req, reply) => {
        const existing = await s.devices.get(req.body.deviceId);
        if (existing) throw new ApiError(409, 'ALREADY_EXISTS', 'Device already exists; use PATCH to update it');
        const device = await s.devices.register(req.body);
        req.log.info({ deviceId: device.deviceId, by: req.user.sub }, 'Device registered');
        return reply.status(201).send({ data: device });
      },
    );

    app.patch(
      '/api/devices/:deviceId',
      {
        preHandler: requireRole('admin'),
        schema: {
          tags: ['devices'],
          summary: 'Update / authorize / block a device (admin)',
          security: bearerSecurity,
          params: deviceIdParam,
          body: updateDeviceBody,
        },
      },
      async (req) => {
        const existing = await s.devices.get(req.params.deviceId);
        if (!existing) throw new ApiError(404, 'NOT_FOUND', 'Device not found');
        const device = await s.devices.update(req.params.deviceId, req.body);
        req.log.info({ deviceId: device.deviceId, by: req.user.sub, changes: Object.keys(req.body) }, 'Device updated');
        return { data: device };
      },
    );

    app.get(
      '/api/devices/:deviceId',
      { preHandler: requireRole('viewer'), schema: { tags: ['devices'], summary: 'Device details', security: bearerSecurity, params: deviceIdParam } },
      async (req) => ({ data: await loadVisibleDevice(req, req.params.deviceId) }),
    );

    app.get(
      '/api/devices/:deviceId/messages',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['devices'],
          summary: 'Messages received from a device (newest first)',
          security: bearerSecurity,
          params: deviceIdParam,
          querystring: paginationQuery.extend(dateRangeQuery.shape).extend({
            processingStatus: z.enum(PROCESSING_STATUSES as [string, ...string[]]).optional(),
            includeRaw: booleanQuery,
          }),
        },
      },
      async (req) => {
        await loadVisibleDevice(req, req.params.deviceId);
        const q = req.query;
        const rangeError = assertDateRange(q);
        if (rangeError) throw new ApiError(400, 'VALIDATION_ERROR', rangeError);
        const { items, total } = await s.messages.list({ ...q, deviceId: req.params.deviceId });
        return paginated(items, total, q.page, q.limit);
      },
    );

    app.get(
      '/api/devices/:deviceId/telemetry',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['devices'],
          summary: 'Normalized telemetry of a device (newest first)',
          security: bearerSecurity,
          params: deviceIdParam,
          querystring: paginationQuery.extend(dateRangeQuery.shape),
        },
      },
      async (req) => {
        await loadVisibleDevice(req, req.params.deviceId);
        const q = req.query;
        const rangeError = assertDateRange(q);
        if (rangeError) throw new ApiError(400, 'VALIDATION_ERROR', rangeError);
        const { items, total } = await s.telemetry.list({ ...q, deviceId: req.params.deviceId });
        return paginated(items, total, q.page, q.limit);
      },
    );

    app.get(
      '/api/devices/:deviceId/latest',
      {
        preHandler: requireRole('viewer'),
        schema: {
          tags: ['devices'],
          summary: 'Latest data of a device: last message, last telemetry row and the last known value of each metric',
          security: bearerSecurity,
          params: deviceIdParam,
        },
      },
      async (req) => {
        const device = await loadVisibleDevice(req, req.params.deviceId);
        const [latestMessage, latestTelemetry, lastKnown] = await Promise.all([
          s.messages.latestForDevice(device.deviceId),
          s.telemetry.latest(device.deviceId),
          s.telemetry.lastKnownValues(device.deviceId),
        ]);
        return { data: { device, latestMessage, latestTelemetry, lastKnownValues: lastKnown } };
      },
    );
  };
}
