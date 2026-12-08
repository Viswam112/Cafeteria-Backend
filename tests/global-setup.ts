import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import EmbeddedPostgres from 'embedded-postgres';
import type { TestProject } from 'vitest/node';

/**
 * Starts an isolated, throw-away PostgreSQL instance (real PostgreSQL binaries via
 * embedded-postgres) in a temp directory, applies the Prisma migrations to it, and exposes
 * its URL to the tests. Tests never touch the database configured in .env.
 *
 * Alternatively point TEST_DATABASE_URL at a dedicated, disposable test database.
 * Every table in it is TRUNCATED by the tests.
 */

declare module 'vitest' {
  export interface ProvidedContext {
    databaseUrl: string;
  }
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address() as net.AddressInfo;
      srv.close(() => resolve(port));
    });
    srv.on('error', reject);
  });
}

function migrate(databaseUrl: string): void {
  const prismaCli = path.resolve('node_modules', 'prisma', 'build', 'index.js');
  execFileSync(process.execPath, [prismaCli, 'migrate', 'deploy'], {
    env: { ...process.env, DATABASE_URL: databaseUrl },
    stdio: 'pipe',
  });
}

export default async function setup(project: TestProject) {
  const external = process.env['TEST_DATABASE_URL'];
  if (external) {
    if (!/test/i.test(new URL(external).pathname)) {
      throw new Error('TEST_DATABASE_URL must point to a database whose name contains "test" (tests truncate all tables)');
    }
    migrate(external);
    project.provide('databaseUrl', external);
    return;
  }

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mqtt-pg-test-'));
  const port = await freePort();
  const pg = new EmbeddedPostgres({
    databaseDir: path.join(dir, 'data'),
    port,
    user: 'postgres',
    password: 'test-only-password',
    persistent: false,
    // Same as a production database: UTF-8 (the service refuses to start otherwise).
    initdbFlags: ['--encoding=UTF8', '--locale=C'],
    onLog: () => undefined,
    onError: () => undefined,
  });
  await pg.initialise();
  await pg.start();
  await pg.createDatabase('mqtt_test');
  const url = `postgresql://postgres:test-only-password@127.0.0.1:${port}/mqtt_test`;
  migrate(url);
  project.provide('databaseUrl', url);

  return async () => {
    await pg.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  };
}
