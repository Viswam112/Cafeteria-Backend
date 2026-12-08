// Launches the Vitest CLI from a normalised working directory.
// On Windows, a lower-case drive letter in the cwd ("d:\..." instead of "D:\...") makes Vitest
// load test files twice and fail with "Cannot read properties of undefined (reading 'config')".
import path from 'node:path';
import { pathToFileURL } from 'node:url';

if (process.platform === 'win32') {
  process.chdir(process.cwd().replace(/^[a-z]:/, (d) => d.toUpperCase()));
}
await import(pathToFileURL(path.join(process.cwd(), 'node_modules', 'vitest', 'vitest.mjs')).href);
