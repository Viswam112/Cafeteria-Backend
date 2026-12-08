import Fastify, { type FastifyBaseLogger, type FastifyInstance } from 'fastify';
import cors from '@fastify/cors';
import helmet from '@fastify/helmet';
import rateLimit from '@fastify/rate-limit';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import websocket from '@fastify/websocket';
import { jsonSchemaTransform, serializerCompiler, validatorCompiler } from 'fastify-type-provider-zod';
import type { Env } from './config/env.js';
import type { Logger } from './utils/logger.js';
import type { DatabaseHandle } from './config/database.js';
import type { MqttConnectionManager } from './mqtt/mqtt.connection.js';
import type { IngestionService } from './services/ingestion.service.js';
import type { TopicSubscriptionService } from './services/subscription.service.js';
import type { MessageService } from './services/message.service.js';
import type { DeviceService } from './services/device.service.js';
import type { TelemetryService } from './services/telemetry.service.js';
import type { StatisticsService } from './services/statistics.service.js';
import type { CafeteriaService } from './services/cafeteria.service.js';
import type { AuthService } from './services/auth.service.js';
import type { Metrics } from './metrics/metrics.js';
import type { WebSocketHub } from './websocket/websocket.server.js';
import { registerAuth } from './middleware/auth.middleware.js';
import { registerErrorHandling } from './middleware/error.middleware.js';
import { healthRoutes } from './routes/health.routes.js';
import { mqttRoutes } from './routes/mqtt.routes.js';
import { deviceRoutes } from './routes/device.routes.js';
import { statisticsRoutes } from './routes/statistics.routes.js';
import { cafeteriaRoutes } from './routes/cafeteria.routes.js';
import { authRoutes } from './routes/auth.routes.js';
import { uuidv7 } from './utils/ids.js';

export interface AppServices {
  database: DatabaseHandle;
  mqtt: MqttConnectionManager;
  ingestion: IngestionService;
  subscriptions: TopicSubscriptionService;
  messages: MessageService;
  devices: DeviceService;
  telemetry: TelemetryService;
  statistics: StatisticsService;
  cafeterias: CafeteriaService;
  auth: AuthService;
  metrics: Metrics;
  wsHub: WebSocketHub;
  isReady: () => boolean;
}

/** Builds the Fastify HTTP/WebSocket server. Independent of the MQTT lifecycle. */
export async function buildHttpApp(env: Env, logger: Logger, services: AppServices): Promise<FastifyInstance> {
  const app = Fastify({
    loggerInstance: logger as FastifyBaseLogger,
    trustProxy: env.TRUST_PROXY,
    bodyLimit: 64 * 1024,
    requestIdHeader: 'x-request-id',
    genReqId: () => uuidv7(),
  }) as FastifyInstance;

  app.setValidatorCompiler(validatorCompiler);
  app.setSerializerCompiler(serializerCompiler);
  registerErrorHandling(app);

  await app.register(helmet, {
    // Swagger UI needs inline scripts/styles; the API itself only serves JSON.
    contentSecurityPolicy: env.SWAGGER_ENABLED ? false : undefined,
  });
  await app.register(cors, {
    origin: env.CORS_ORIGINS.length === 0 ? false : env.CORS_ORIGINS.includes('*') ? true : env.CORS_ORIGINS,
    methods: ['GET', 'POST', 'PATCH', 'DELETE', 'OPTIONS'],
    allowedHeaders: ['Authorization', 'Content-Type', 'X-Request-Id'],
    maxAge: 600,
  });
  await app.register(rateLimit, {
    global: true,
    max: env.RATE_LIMIT_MAX,
    timeWindow: env.RATE_LIMIT_WINDOW_MS,
  });
  await registerAuth(app, { secret: env.API_AUTH_SECRET, issuer: env.JWT_ISSUER, audience: env.JWT_AUDIENCE });
  await app.register(websocket, { options: { maxPayload: 64 * 1024 } });

  if (env.SWAGGER_ENABLED) {
    await app.register(swagger, {
      openapi: {
        info: {
          title: 'MQTT to PostgreSQL ingestion API',
          description: 'Stored MQTT messages, devices, telemetry and statistics. Real-time stream: WebSocket /ws?token=<JWT>.',
          version: '1.0.0',
        },
        components: { securitySchemes: { bearerAuth: { type: 'http', scheme: 'bearer', bearerFormat: 'JWT' } } },
      },
      transform: jsonSchemaTransform,
    });
    await app.register(swaggerUi, { routePrefix: '/docs' });
  }

  await app.register(healthRoutes(services));
  await app.register(mqttRoutes(services));
  await app.register(deviceRoutes(services));
  await app.register(statisticsRoutes(services));
  await app.register(cafeteriaRoutes(services));
  await app.register(
    authRoutes(services, {
      registrationEnabled: env.AUTH_REGISTRATION_ENABLED,
      tokenTtl: env.AUTH_TOKEN_TTL,
      rateLimitMax: env.AUTH_RATE_LIMIT_MAX,
    }),
  );
  await app.register(async (instance) => services.wsHub.register(instance));

  return app;
}
