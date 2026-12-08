import type { FastifyError, FastifyInstance } from 'fastify';
import { hasZodFastifySchemaValidationErrors, isResponseSerializationError } from 'fastify-type-provider-zod';

/** Error with an HTTP status and a stable machine-readable code, safe to show to API clients. */
export class ApiError extends Error {
  constructor(
    readonly statusCode: number,
    readonly code: string,
    message: string,
    readonly details?: unknown,
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

export interface ErrorBody {
  error: { statusCode: number; code: string; message: string; details?: unknown };
  requestId: string;
}

/**
 * Structured error responses. Internal exceptions are logged in full but never exposed:
 * clients receive a generic message and the request id for correlation.
 */
export function registerErrorHandling(app: FastifyInstance): void {
  app.setErrorHandler((error: FastifyError | ApiError | Error, request, reply) => {
    const requestId = String(request.id);

    if (hasZodFastifySchemaValidationErrors(error)) {
      const body: ErrorBody = {
        error: {
          statusCode: 400,
          code: 'VALIDATION_ERROR',
          message: 'Request validation failed',
          details: error.validation.map((v) => ({
            location: error.validationContext,
            path: v.instancePath || ((v.params as { issue?: { path?: PropertyKey[] } })?.issue?.path ?? []).map(String).join('.'),
            message: v.message,
          })),
        },
        requestId,
      };
      return reply.status(400).send(body);
    }

    if (error instanceof ApiError) {
      if (error.statusCode >= 500) request.log.error({ err: error }, 'API error');
      return reply.status(error.statusCode).send({
        error: { statusCode: error.statusCode, code: error.code, message: error.message, ...(error.details ? { details: error.details } : {}) },
        requestId,
      } satisfies ErrorBody);
    }

    if (isResponseSerializationError(error)) {
      request.log.error({ err: error }, 'Response serialization failed');
      return reply.status(500).send({ error: { statusCode: 500, code: 'INTERNAL_ERROR', message: 'Internal server error' }, requestId });
    }

    const statusCode = (error as FastifyError).statusCode;
    if (statusCode && statusCode >= 400 && statusCode < 500) {
      // Fastify-generated client errors (bad JSON body, payload too large, rate limit, ...)
      const code = statusCode === 429 ? 'RATE_LIMITED' : ((error as FastifyError).code ?? 'BAD_REQUEST');
      return reply.status(statusCode).send({ error: { statusCode, code, message: error.message }, requestId } satisfies ErrorBody);
    }

    request.log.error({ err: error }, 'Unhandled API error');
    return reply.status(500).send({
      error: { statusCode: 500, code: 'INTERNAL_ERROR', message: 'Internal server error' },
      requestId,
    } satisfies ErrorBody);
  });

  app.setNotFoundHandler((request, reply) => {
    reply.status(404).send({
      error: { statusCode: 404, code: 'NOT_FOUND', message: `Route ${request.method} ${request.url.split('?')[0]} not found` },
      requestId: String(request.id),
    } satisfies ErrorBody);
  });
}
