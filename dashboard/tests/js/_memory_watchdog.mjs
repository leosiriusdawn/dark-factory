// Bounds this process's memory: a worker thread polls RSS + swap and SIGKILLs
// the process past a ceiling, so the bound holds even while the main thread
// is blocked in synchronous code. A helper module, not a test.
import { Worker } from 'node:worker_threads';

export const MEMORY_CEILING_ENV = 'DF_JS_TEST_MEMORY_CEILING_MIB';
export const DEFAULT_MEMORY_CEILING_MIB = 4096;

const POLL_MS = 200;

export function memoryCeilingMib(env = process.env) {
  const value = env[MEMORY_CEILING_ENV];
  if (value === undefined || value === '') return DEFAULT_MEMORY_CEILING_MIB;
  if (!/^[1-9]\d*$/.test(value)) {
    throw new Error(`${MEMORY_CEILING_ENV}=${JSON.stringify(value)} is not a positive whole number of MiB`);
  }
  return Number(value);
}

export function watchProcessMemory({ hint }) {
  const ceilingMib = memoryCeilingMib();
  const worker = new Worker(new URL('./_memory_watchdog_worker.mjs', import.meta.url), {
    workerData: { ceilingKib: ceilingMib * 1024, pollMs: POLL_MS, envName: MEMORY_CEILING_ENV, hint },
  });
  worker.unref();
}
