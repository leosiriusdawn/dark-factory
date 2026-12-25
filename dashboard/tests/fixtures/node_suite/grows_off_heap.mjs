// Retains untouched ArrayBuffers, which live outside the V8 heap, up to a self-limit of 8 GiB.
// The pages are never written, so even unbounded this stays at tens of MB of RSS.
// An allocation failure is left to throw. Run only by dashboard/tests/test_node_suite.py.
import test from 'node:test';

const CHUNK_BYTES = 64 * 2 ** 20;
const SELF_LIMIT_BYTES = 8 * 2 ** 30;

test('retains off-heap memory until the data limit stops it', () => {
  const kept = [];
  for (let total = 0; total < SELF_LIMIT_BYTES; total += CHUNK_BYTES) {
    kept.push(new ArrayBuffer(CHUNK_BYTES));
  }
  console.log(`ESCAPED the data limit holding ${kept.length} buffers`);
});
