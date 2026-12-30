// Grows the V8 heap; self-limits at 1.5 GiB so a missing heap cap costs the host little.
// Run only by dashboard/tests/test_node_suite.py, never by the tests/js glob.
import test from 'node:test';

const SELF_LIMIT_BYTES = 1.5 * 2 ** 30;

test('grows the heap until the heap cap stops it', () => {
  const kept = [];
  for (let n = 0; process.memoryUsage().heapUsed < SELF_LIMIT_BYTES; n += 1) {
    kept.push({ a: new Array(1000).fill(n) });
  }
  console.log(`ESCAPED the heap cap holding ${kept.length} objects`);
});
