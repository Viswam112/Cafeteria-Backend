import { z } from 'zod';
import type { FastifyPluginAsyncZod } from 'fastify-type-provider-zod';
import type { AppServices } from '../app.js';
import { requireRole } from '../middleware/auth.middleware.js';
import { ApiError } from '../middleware/error.middleware.js';
import { EmailTakenError } from '../services/auth.service.js';
import { bearerSecurity } from './schemas.js';

export interface AuthRouteOptions {
  registrationEnabled: boolean;
  /** Token lifetime, e.g. "12h". */
  tokenTtl: string;
  /** Login / register attempts per IP per minute. */
  rateLimitMax: number;
}

const email = z.string().trim().toLowerCase().max(320).email('must be a valid email address');
const password = z.string().min(8, 'must be at least 8 characters').max(200);

export function authRoutes(s: AppServices, opts: AuthRouteOptions): FastifyPluginAsyncZod {
  return async (app) => {
    const strictLimit = { rateLimit: { max: opts.rateLimitMax, timeWindow: 60_000 } };

    app.post(
      '/api/auth/login',
      {
        config: strictLimit,
        schema: {
          tags: ['auth'],
          summary: 'Sign in with email and password; returns an API bearer token',
          body: z.object({ email, password: z.string().min(1).max(200) }),
        },
      },
      async (req) => {
        const user = await s.auth.authenticate(req.body.email, req.body.password);
        if (!user) throw new ApiError(401, 'INVALID_CREDENTIALS', 'Invalid email or password');
        const token = app.jwt.sign({ sub: user.id, role: user.role }, { expiresIn: opts.tokenTtl });
        const { exp } = app.jwt.decode<{ exp: number }>(token) ?? { exp: 0 };
        req.log.info({ userId: user.id }, 'User signed in');
        return { data: { token, expiresAt: new Date(exp * 1000).toISOString(), user } };
      },
    );

    app.post(
      '/api/auth/register',
      {
        config: strictLimit,
        schema: {
          tags: ['auth'],
          summary: 'Create a viewer account (when AUTH_REGISTRATION_ENABLED=true)',
          body: z.object({ name: z.string().trim().min(1).max(255), email, password }),
        },
      },
      async (req, reply) => {
        if (!opts.registrationEnabled) throw new ApiError(403, 'REGISTRATION_DISABLED', 'Self-registration is disabled; ask an administrator for an account');
        try {
          const user = await s.auth.register({ ...req.body, role: 'viewer' });
          req.log.info({ userId: user.id }, 'User registered');
          return reply.status(201).send({ data: user });
        } catch (err) {
          if (err instanceof EmailTakenError) throw new ApiError(409, 'ALREADY_EXISTS', err.message);
          throw err;
        }
      },
    );

    app.get(
      '/api/auth/me',
      {
        preHandler: requireRole('viewer'),
        schema: { tags: ['auth'], summary: 'The signed-in user', security: bearerSecurity },
      },
      async (req) => {
        const user = await s.auth.getById(req.user.sub);
        // Tokens created with `npm run token` belong to API clients, not to a user account.
        return { data: user ?? { id: req.user.sub, email: null, name: req.user.sub, role: req.user.role } };
      },
    );
  };
}
