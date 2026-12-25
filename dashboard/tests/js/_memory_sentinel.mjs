// A child entry run only by dashboard/tests/test_js_memory_watchdog.py, launched
// directly as `node _memory_sentinel.mjs <bound> <mode>`, with no wrapper, no
// data limit and no heap cap. The leading underscore keeps it off the
// *.test.mjs glob.
//
// <bound> is how the process bounds itself: 'watchdog' starts the memory
// watchdog with its own hint, 'harness' only imports dom_harness.mjs.
// <mode> 'idle' exits at once; 'grow' holds touched memory up to a self-limit
// past the ceiling and then spins, so only a bound can stop it. It writes with
// fs.writeSync because the main thread never yields once it grows.
import fs from 'node:fs';

import { memoryCeilingMib, watchProcessMemory } from './_memory_watchdog.mjs';

const CHUNK_BYTES = 32 * 2 ** 20;
const OVERSHOOT_MIB = 256;

const BOUNDS = {
  watchdog: async () => watchProcessMemory({ hint: 'sentinel hint: probe' }),
  harness: async () => {
    await import('./dom_harness.mjs');
  },
};

// Module scope keeps the grown chunks reachable while the process spins, so no
// collection can release them before a bound stops it.
const retainedChunks = [];

function spinForever() {
  for (;;);
}

function growUntilKilled() {
  fs.writeSync(1, `SENTINEL GROWING pid=${process.pid}\n`);
  const selfLimitBytes = (memoryCeilingMib() + OVERSHOOT_MIB) * 2 ** 20;
  for (let total = 0; total < selfLimitBytes; total += CHUNK_BYTES) {
    retainedChunks.push(new Uint8Array(CHUNK_BYTES).fill(1));
  }
  spinForever();
}

const MODES = {
  idle: () => fs.writeSync(1, 'SENTINEL IDLE\n'),
  grow: growUntilKilled,
};

const [bound, mode] = process.argv.slice(2);
if (!Object.hasOwn(BOUNDS, bound)) throw new Error(`unknown bound ${JSON.stringify(bound)}: expected one of ${Object.keys(BOUNDS)}`);
if (!Object.hasOwn(MODES, mode)) throw new Error(`unknown mode ${JSON.stringify(mode)}: expected one of ${Object.keys(MODES)}`);

await BOUNDS[bound]();
MODES[mode]();
