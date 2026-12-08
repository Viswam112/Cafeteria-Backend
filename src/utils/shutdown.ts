import type { Logger } from './logger.js';

/**
 * Installs signal and fatal-error handlers that run `stop` exactly once, then exit.
 * A hard deadline guarantees the process exits even if shutdown hangs.
 */
export function installShutdownHandlers(stop: () => Promise<void>, logger: Logger, hardTimeoutMs: number): void {
  let shuttingDown = false;

  const shutdown = (reason: string, exitCode: number) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info({ reason }, 'Shutdown requested');
    const timer = setTimeout(() => {
      logger.fatal({ timeoutMs: hardTimeoutMs }, 'Graceful shutdown timed out; forcing exit');
      process.exit(exitCode || 1);
    }, hardTimeoutMs);
    timer.unref();
    stop()
      .then(() => process.exit(exitCode))
      .catch((err) => {
        logger.fatal({ err }, 'Error during shutdown');
        process.exit(1);
      });
  };

  for (const signal of ['SIGINT', 'SIGTERM', 'SIGBREAK', 'SIGHUP'] as const) {
    process.on(signal, () => shutdown(signal, 0));
  }
  // PM2 on Windows sends a "shutdown" message instead of a signal.
  process.on('message', (msg) => {
    if (msg === 'shutdown') shutdown('pm2 shutdown message', 0);
  });
  process.on('uncaughtException', (err) => {
    logger.fatal({ err }, 'Uncaught exception');
    shutdown('uncaughtException', 1);
  });
  process.on('unhandledRejection', (reason) => {
    logger.fatal({ err: reason }, 'Unhandled promise rejection');
    shutdown('unhandledRejection', 1);
  });
}
