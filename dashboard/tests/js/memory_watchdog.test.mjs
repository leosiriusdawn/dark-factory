// The memory watchdog's ceiling parse. Its process-level behaviour is pinned
// by dashboard/tests/test_js_memory_watchdog.py, which launches node directly.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { DEFAULT_MEMORY_CEILING_MIB, MEMORY_CEILING_ENV, memoryCeilingMib } from './_memory_watchdog.mjs';

test('an unset or empty ceiling is the default', () => {
  assert.equal(memoryCeilingMib({}), DEFAULT_MEMORY_CEILING_MIB);
  assert.equal(memoryCeilingMib({ [MEMORY_CEILING_ENV]: '' }), DEFAULT_MEMORY_CEILING_MIB);
});

test('a positive whole number of MiB is the ceiling', () => {
  assert.equal(memoryCeilingMib({ [MEMORY_CEILING_ENV]: '512' }), 512);
});

for (const value of ['0', '-1', '1.5', '4G', 'abc', ' 512']) {
  test(`a malformed ceiling ${JSON.stringify(value)} is refused, naming the variable and the value`, () => {
    assert.throws(
      () => memoryCeilingMib({ [MEMORY_CEILING_ENV]: value }),
      (error) => error instanceof Error && error.message.includes(MEMORY_CEILING_ENV) && error.message.includes(value),
    );
  });
}
