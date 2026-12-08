import 'dotenv/config';
import { EnvValidationError, loadEnv, type Env } from './config/env.js';
import { createLogger } from './utils/logger.js';
import { installShutdownHandlers } from './utils/shutdown.js';
import { createApplication } from './application.js';

async function main(): Promise<void> {
  let env: Env;
  try {
    env = loadEnv();
  } catch (err) {
    if (err instanceof EnvValidationError) {
      console.error(err.message);
      console.error('See .env.example for the full list of settings.');
      process.exit(1);
    }
    throw err;
  }

  const logger = createLogger({ level: env.LOG_LEVEL, pretty: env.NODE_ENV === 'development' && process.stdout.isTTY });
  const app = await createApplication(env, logger, {
    onFatal: (err) => {
      logger.fatal({ err }, err.message);
      void app.stop().finally(() => process.exit(1));
    },
  });
  // Extra headroom over the drain timeout for MQTT/HTTP/DB close.
  installShutdownHandlers(() => app.stop(), logger, env.SHUTDOWN_TIMEOUT_MS + 15_000);
  try {
    await app.start();
  } catch (err) {
    logger.fatal({ err }, 'Startup failed');
    await app.stop().catch(() => undefined);
    process.exit(1);
  }
}

main().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
