// Reports the V8 heap limit and the RLIMIT_DATA soft value this per-file child runs under.
// Run only by dashboard/tests/test_node_suite.py, never by the tests/js glob.
import { readFileSync } from 'node:fs';
import test from 'node:test';
import v8 from 'node:v8';

test('reports the bounds this file runs under', () => {
  const heapMib = Math.round(v8.getHeapStatistics().heap_size_limit / 2 ** 20);
  const row = readFileSync('/proc/self/limits', 'utf8')
    .split('\n')
    .find((line) => line.startsWith('Max data size'));
  const soft = row.slice('Max data size'.length).trim().split(/\s+/)[0];
  console.log(`HEAP_LIMIT_MIB ${heapMib}`);
  console.log(`DATA_LIMIT_BYTES ${soft}`);
});
