// scheduler_wire.js::expandSchedulerWire — the client's one inverse of
// dashboard/src/dashboard/data/scheduler_wire.py::compact_scheduler. The wire
// below is hand-built; dashboard/tests/test_scheduler_wire.py proves the round
// trip against the Python encoder.
//
// Default-import and destructure: the classic script resolves as CommonJS, and
// a named import of a variable-assigned module.exports comes back undefined.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import schedulerWire from '../../src/dashboard/static/redux/scheduler_wire.js';

const { expandSchedulerWire } = schedulerWire;

const ROW_DEFAULTS = {
  declared_priority: null,
  effective_priority: null,
  priority_differs: false,
  skip_count: 0,
  park_state: null,
  age_seconds: 0,
  lock_ix: [],
  pinned: false,
  reserve_now: false,
  boost_tier: null,
  ttl_until: null,
};

const MODULE_DEFAULTS = {
  holders: [],
  holder: null,
  at_holder_limit: false,
  contention: 0,
  holder_project: null,
  holder_live: null,
  parked_by: null,
  parked_by_project: null,
  parked_owner_live: false,
  park_stack: [],
  has_dead_park: false,
};

const PASS_THROUGH = {
  events_by_task: { 'alpha:1': { bins: [0, 2, 1] } },
  snapshot_at: '2026-12-13T21:00:00+00:00',
  offline: true,
  offline_projects: ['gamma'],
  degraded: false,
  degraded_projects: [],
  paused: true,
  paused_projects: ['beta'],
  recovery_events: [{ project: 'alpha', event_type: 'stale_lock_swept' }],
  recovery_event_counts: { alpha: 1, beta: 0 },
};

function compactWire(overrides = {}) {
  return {
    rows: [
      { task_id: '1', title: 'one', effective_priority: 'high', priority_differs: true, lock_ix: [1, 0], project: 'alpha' },
      { task_id: '2', title: 'two', pinned: true, skip_count: 3, project: 'beta' },
      { task_id: '3', title: 'three', project: 'beta', lock_ix: [0] },
    ],
    modules: [
      { path_ix: 0, contention: 2, holders: ['1'], holder: '1', holder_project: 'alpha', at_holder_limit: true, project: 'alpha' },
      { path_ix: 1, project: 'alpha' },
      { path_ix: 0, project: 'beta' },
    ],
    pin_queue: [{ task_id: '2', order: 0, project: 'beta' }],
    paths: ['src/shared', 'src/alpha'],
    project_roots: { alpha: '/srv/alpha', beta: '/srv/beta' },
    row_defaults: structuredClone(ROW_DEFAULTS),
    module_defaults: structuredClone(MODULE_DEFAULTS),
    ...structuredClone(PASS_THROUGH),
    ...overrides,
  };
}

const { lock_ix: _unusedLockIx, ...ROW_DEFAULTS_BUT_LOCK_IX } = ROW_DEFAULTS;

test('every row gets every row default, under its own keys', () => {
  const { rows } = expandSchedulerWire(compactWire());

  assert.deepEqual(rows[1], {
    ...ROW_DEFAULTS_BUT_LOCK_IX,
    task_id: '2', title: 'two', pinned: true, skip_count: 3, project: 'beta',
    lock_set: [], project_root: '/srv/beta',
  });
});

test('lock_set is rebuilt from paths in lock_ix order and lock_ix is gone', () => {
  const { rows } = expandSchedulerWire(compactWire());

  assert.deepEqual(rows[0].lock_set, ['src/alpha', 'src/shared']);
  assert.deepEqual(rows[2].lock_set, ['src/shared']);
  assert.ok(rows.every((row) => !('lock_ix' in row)));
});

test('a row with no lock_ix gets an empty lock_set', () => {
  const { rows } = expandSchedulerWire(compactWire());

  assert.deepEqual(rows[1].lock_set, []);
});

test('each row gets its project root', () => {
  const { rows } = expandSchedulerWire(compactWire());

  assert.deepEqual(rows.map((row) => row.project_root), ['/srv/alpha', '/srv/beta', '/srv/beta']);
});

test('every module gets its path and its defaults, and path_ix is gone', () => {
  const { modules } = expandSchedulerWire(compactWire());

  assert.deepEqual(modules[0], {
    ...MODULE_DEFAULTS,
    path: 'src/shared', contention: 2, holders: ['1'], holder: '1',
    holder_project: 'alpha', at_holder_limit: true, project: 'alpha',
  });
  assert.deepEqual(modules[1], { ...MODULE_DEFAULTS, path: 'src/alpha', project: 'alpha' });
  assert.deepEqual(modules[2], { ...MODULE_DEFAULTS, path: 'src/shared', project: 'beta' });
});

test('every pin gets its project root', () => {
  const { pin_queue: pins } = expandSchedulerWire(compactWire());

  assert.deepEqual(pins, [{ task_id: '2', order: 0, project: 'beta', project_root: '/srv/beta' }]);
});

test('the tables leave and every other key passes through by value', () => {
  const { rows, modules, pin_queue: pins, ...rest } = expandSchedulerWire(compactWire());

  assert.deepEqual(rest, PASS_THROUGH);
});

test('a lock_ix outside paths is refused naming the index and the table length', () => {
  const wire = compactWire();
  wire.rows[0].lock_ix = [17];

  assert.throws(() => expandSchedulerWire(wire), (err) => (
    err instanceof Error && err.message.includes('17') && err.message.includes(String(wire.paths.length))
  ));
});

test('a path_ix outside paths is refused naming the index and the table length', () => {
  const wire = compactWire();
  wire.modules[1].path_ix = 9;

  assert.throws(() => expandSchedulerWire(wire), (err) => (
    err instanceof Error && err.message.includes('9') && err.message.includes(String(wire.paths.length))
  ));
});

test('a negative or fractional index is refused', () => {
  for (const bad of [-1, 0.5]) {
    const wire = compactWire();
    wire.rows[2].lock_ix = [bad];

    assert.throws(() => expandSchedulerWire(wire), (err) => err instanceof Error && err.message.includes(String(bad)));
  }
});

test('a row with no lock_ix, on a wire whose row_defaults has none, is refused naming the row', () => {
  const wire = compactWire({ row_defaults: ROW_DEFAULTS_BUT_LOCK_IX });

  assert.throws(() => expandSchedulerWire(wire), (err) => (
    err instanceof Error && err.message.includes('lock_ix') && err.message.includes('beta')
      && err.message.includes('"2"')
  ));
});

test('a row whose project has no root is refused naming the project', () => {
  const wire = compactWire();
  wire.rows[0].project = 'gamma';

  assert.throws(() => expandSchedulerWire(wire), (err) => err instanceof Error && err.message.includes('gamma'));
});

test('a pin whose project has no root is refused naming the project', () => {
  const wire = compactWire();
  wire.pin_queue[0].project = 'delta';

  assert.throws(() => expandSchedulerWire(wire), (err) => err instanceof Error && err.message.includes('delta'));
});

test('a wire with no paths array is refused saying so', () => {
  const { paths: _unusedPaths, ...wire } = compactWire();

  assert.throws(() => expandSchedulerWire(wire), (err) => err instanceof Error && err.message.includes('paths'));
});

test('a wire missing a table object is refused naming it', () => {
  for (const key of ['project_roots', 'row_defaults', 'module_defaults']) {
    const wire = compactWire({ [key]: null });

    assert.throws(() => expandSchedulerWire(wire), (err) => err instanceof Error && err.message.includes(key));
  }
});

function tryMutate(mutate) {
  try {
    mutate();
  } catch {
    // A frozen default refuses the write, which is one of the two acceptable outcomes.
  }
}

test('mutating one entry\'s default array never reaches another entry', () => {
  const wire = compactWire();
  wire.rows.push({ task_id: '4', title: 'four', project: 'alpha' });
  const { rows, modules } = expandSchedulerWire(wire);

  tryMutate(() => modules[1].holders.push('intruder'));
  tryMutate(() => modules[1].park_stack.push({ owner: 'intruder' }));
  tryMutate(() => rows[1].lock_set.push('intruder'));

  assert.deepEqual(modules[2].holders, []);
  assert.deepEqual(modules[2].park_stack, []);
  assert.deepEqual(rows[3].lock_set, []);
  assert.deepEqual(expandSchedulerWire(wire).modules[1].holders, []);
});
