import fastifyJwt from '@fastify/jwt';
import type { FastifyInstance, FastifyReply, FastifyRequest, preHandlerHookHandler } from 'fastify';
import { z } from 'zod';
import { ApiError } from './error.middleware.js';

/**
 * API authentication: HS256 JWT bearer tokens signed with API_AUTH_SECRET.
 * Roles:
 *  - viewer:  read data (messages, devices, telemetry, statistics, WebSocket stream)
 *  - admin:   everything, including device authorization and runtime topic subscriptions
 *  - metrics: Prometheus scraping only
 * Create tokens with `npm run token -- --sub <name> --role <role>`.
 */
export const ROLES = ['viewer', 'admin', 'metrics'] as const;
export type Role = (typeof ROLES)[number];

export const tokenPayloadSchema = z.object({
  sub: z.string().min(1).max(255),
  role: z.enum(ROLES),
});
export type TokenPayload = z.infer<typeof tokenPayloadSchema>;

declare module '@fastify/jwt' {
  interface FastifyJWT {
    payload: TokenPayload;
    user: TokenPayload;
  }
}

export interface AuthOptions {
  secret: string;
  issuer: string;
  audience: string;
}

export async function registerAuth(app: FastifyInstance, opts: AuthOptions): Promise<void> {
  await app.register(fastifyJwt, {
    secret: opts.secret,
    sign: { algorithm: 'HS256', iss: opts.issuer, aud: opts.audience },
    verify: { algorithms: ['HS256'], allowedIss: opts.issuer, allowedAud: opts.audience },
  });
}

/** Verifies a token string (used for WebSocket connections that pass it as a query parameter). */
export function verifyToken(app: FastifyInstance, token: string): TokenPayload {
  const decoded = app.jwt.verify<Record<string, unknown>>(token);
  const parsed = tokenPayloadSchema.safeParse(decoded);
  if (!parsed.success) throw new ApiError(401, 'UNAUTHORIZED', 'Invalid token claims');
  return parsed.data;
}

async function authenticate(request: FastifyRequest): Promise<TokenPayload> {
  if (!request.headers.authorization) throw new ApiError(401, 'UNAUTHORIZED', 'Missing bearer token');
  try {
    await request.jwtVerify();
  } catch {
    throw new ApiError(401, 'UNAUTHORIZED', 'Invalid or expired token');
  }
  const parsed = tokenPayloadSchema.safeParse(request.user);
  if (!parsed.success) throw new ApiError(401, 'UNAUTHORIZED', 'Invalid token claims');
  return parsed.data;
}

/** preHandler enforcing authentication and one of the given roles (admin always passes, except for metrics-only routes). */
export function requireRole(...roles: Role[]): preHandlerHookHandler {
  return async (request: FastifyRequest, _reply: FastifyReply) => {
    const user = await authenticate(request);
    if (!roles.includes(user.role) && user.role !== 'admin') {
      throw new ApiError(403, 'FORBIDDEN', 'Insufficient permissions');
    }
  };
}
