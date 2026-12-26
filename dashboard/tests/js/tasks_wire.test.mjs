// tasks_wire.js::expandTasksSnapshot — the client's one inverse of
// dashboard/src/dashboard/data/tasks_wire.py::snapshot_entry. The wire below is
// hand-built; dashboard/tests/test_tasks_wire.py proves the round trip against
// the Python encoder.
//
// Default-import and destructure: the classic script resolves as CommonJS, and
// a named import of a variable-assigned module.exports comes back undefined.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import tasksWire from '../../src/dashboard/static/redux/tasks_wire.js';

const { expandTasksSnapshot } = tasksWire;

const ROW_DEFAULTS = {
  status: 'pending',
  agent: null,
  loops: 0,
  attempts: 0,
  lane: null,
  phase: null,
  lane_state: null,
  runtime_offline: false,
  runtime_status: 'ok',
  queued_work: null,
  claimant_run_id: null,
  heartbeat_at: null,
  stranded: false,
  created_at_source: 'stamped',
  train: null,
  external_deps: [],
  prd: null,
  started: 0,
};

const CENSUS = {
  value: { total: 3, counts: { pending: 2, 'in-progress': 1 } },
  as_of: '2026-12-26T07:00:00+00:00',
  state: 'fresh',
  reason: null,
  freshness_bound_seconds: 45,
};

const ROWS_DATUM = {
  as_of: '2026-12-26T07:00:01+00:00',
  state: 'stale',
  reason: 'rows read failed; last good',
  freshness_bound_seconds: 45,
};

function plainRow(id) {
  return { id: `alpha/${id}`, title: `task ${id}`, created_at: '2026-11-12T09:10:17.253Z', deps: [] };
}

function busyRow() {
  return {
    ...plainRow(7),
    status: 'in-progress',
    runtime_offline: true,
    runtime_status: 'unreachable',
    created_at_source: null,
    loops: null,
  };
}

function compactEntry(project, rows) {
  return {
    census: structuredClone(CENSUS),
    rows: { ...structuredClone(ROWS_DATUM), value: rows },
    in_progress_live: 1,
    in_progress_stranded: 0,
    skew_seconds: 1,
    row_defaults: { ...structuredClone(ROW_DEFAULTS), project },
  };
}

function rowlessEntry(reason) {
  return {
    census: structuredClone(CENSUS),
    rows: { value: null, as_of: null, state: 'unknown', reason, freshness_bound_seconds: 45 },
    in_progress_live: null,
    in_progress_stranded: null,
    skew_seconds: null,
  };
}

function compactSnapshot() {
  return {
    alpha: compactEntry('alpha', [plainRow(1), busyRow(), plainRow(2)]),
    beta: rowlessEntry('rows not requested by the census projection'),
  };
}

test('each row is its entry\'s row_defaults overlaid by its own keys, and row_defaults leaves', () => {
  const { alpha } = expandTasksSnapshot(compactSnapshot());

  assert.deepEqual(alpha.rows.value[0], { ...ROW_DEFAULTS, project: 'alpha', ...plainRow(1) });
  assert.ok(!('row_defaults' in alpha));
});

test('the entry\'s other keys and the rows Datum\'s provenance cross unchanged', () => {
  const { alpha } = expandTasksSnapshot(compactSnapshot());
  const { rows, ...rest } = alpha;
  const { value, ...provenance } = rows;

  assert.deepEqual(rest, {
    census: CENSUS, in_progress_live: 1, in_progress_stranded: 0, skew_seconds: 1,
  });
  assert.deepEqual(provenance, ROWS_DATUM);
  assert.equal(value.length, 3);
});

test('a row\'s own value wins over its default', () => {
  const { alpha } = expandTasksSnapshot(compactSnapshot());
  const busy = alpha.rows.value[1];

  assert.equal(busy.status, 'in-progress');
  assert.equal(busy.runtime_offline, true);
  assert.equal(busy.runtime_status, 'unreachable');
  assert.equal(busy.created_at_source, null);
  assert.equal(busy.loops, null);
  assert.equal(busy.attempts, 0);
});

test('a row naming another project keeps it', () => {
  const snapshot = compactSnapshot();
  snapshot.alpha.rows.value[0].project = 'gamma';

  assert.equal(expandTasksSnapshot(snapshot).alpha.rows.value[0].project, 'gamma');
});

test('an entry with no row list passes through unchanged', () => {
  const expanded = expandTasksSnapshot(compactSnapshot());

  assert.deepEqual(expanded.beta, rowlessEntry('rows not requested by the census projection'));
});

test('a census-projection snapshot, all rows withheld, passes through unchanged', () => {
  const census = {
    alpha: rowlessEntry('rows not requested by the census projection'),
    beta: rowlessEntry('fused-memory unreachable'),
  };

  assert.deepEqual(expandTasksSnapshot(structuredClone(census)), census);
});

test('an empty snapshot expands to an empty snapshot', () => {
  assert.deepEqual(expandTasksSnapshot({}), {});
});

test('an empty row list still expands, and still needs its row_defaults', () => {
  const { alpha } = expandTasksSnapshot({ alpha: compactEntry('alpha', []) });

  assert.deepEqual(alpha.rows.value, []);
  assert.ok(!('row_defaults' in alpha));
});

test('an entry with a row list but no row_defaults object is refused naming the project', () => {
  for (const bad of [undefined, null, [], 'pending']) {
    const snapshot = compactSnapshot();
    if (bad === undefined) delete snapshot.alpha.row_defaults;
    else snapshot.alpha.row_defaults = bad;

    assert.throws(
      () => expandTasksSnapshot(snapshot),
      (err) => err instanceof Error && err.message.includes('"alpha"') && err.message.includes('row_defaults'),
    );
  }
});

test('a TASKS_SNAPSHOT that is not an object is refused', () => {
  for (const bad of [null, [], 'snapshot', 7]) {
    assert.throws(
      () => expandTasksSnapshot(bad),
      (err) => err instanceof Error && err.message.includes('TASKS_SNAPSHOT'),
    );
  }
});

function tryMutate(mutate) {
  try {
    mutate();
  } catch {
    // A frozen default refuses the write, which is one of the two acceptable outcomes.
  }
}

test('mutating one row\'s defaulted container never reaches another row', () => {
  const snapshot = compactSnapshot();
  const { alpha } = expandTasksSnapshot(snapshot);

  tryMutate(() => alpha.rows.value[0].external_deps.push({ id: 'intruder', status: 'unknown' }));

  assert.deepEqual(alpha.rows.value[2].external_deps, []);
  assert.deepEqual(expandTasksSnapshot(snapshot).alpha.rows.value[0].external_deps, []);
});

test('the input is not mutated', () => {
  const snapshot = compactSnapshot();
  const before = structuredClone(snapshot);

  expandTasksSnapshot(snapshot);

  assert.deepEqual(snapshot, before);
});
