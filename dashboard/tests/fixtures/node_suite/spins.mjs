// Records its pid in $NODE_SUITE_PID_FILE, then spins forever: only a bound can stop it.
// Run only by dashboard/tests/test_node_suite.py, never by the tests/js glob.
import { writeFileSync } from 'node:fs';
import test from 'node:test';

test('spins until something kills it', () => {
  writeFileSync(process.env.NODE_SUITE_PID_FILE, String(process.pid));
  for (;;) {}
});
