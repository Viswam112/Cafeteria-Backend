import { z } from 'zod';

/** Shared request schemas. */

export const paginationQuery = z.object({
  page: z.coerce.number().int().min(1).max(1_000_000).default(1),
  limit: z.coerce.number().int().min(1).max(500).default(50),
});

const isoDate = z
  .string()
  .trim()
  .refine((v) => !Number.isNaN(Date.parse(v)), 'must be an ISO-8601 date or date-time')
  .transform((v) => new Date(v));

export const dateRangeQuery = z.object({
  startDate: isoDate.optional().describe('Inclusive lower bound (ISO-8601)'),
  endDate: isoDate.optional().describe('Inclusive upper bound (ISO-8601)'),
});

export const deviceIdParam = z.object({
  deviceId: z
    .string()
    .min(1)
    .max(128)
    .regex(/^[A-Za-z0-9][A-Za-z0-9._:-]*$/, 'invalid device id'),
});

export const booleanQuery = z
  .enum(['true', 'false'])
  .transform((v) => v === 'true')
  .optional();

export function paginated<T>(items: T[], total: number, page: number, limit: number) {
  return {
    data: items,
    pagination: { page, limit, total, totalPages: Math.ceil(total / limit) },
  };
}

export function assertDateRange(q: { startDate?: Date | undefined; endDate?: Date | undefined }): string | null {
  if (q.startDate && q.endDate && q.startDate > q.endDate) return 'startDate must be before endDate';
  return null;
}

export const bearerSecurity = [{ bearerAuth: [] }];
