// escalations_wire.js::expandEscalations — the client's one inverse of
// dashboard/src/dashboard/data/escalations_wire.py::compact_escalations. The
// wire below is hand-built; dashboard/tests/test_escalations_wire.py proves the
// round trip against the Python encoder.
//
// Default-import and destructure: the classic script resolves as CommonJS, and
// a named import of a variable-assigned module.exports comes back undefined.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import escalationsWire from '../../src/dashboard/static/redux/escalations_wire.js';

const { expandEscalations } = escalationsWire;

const FRESH = { as_of: '2026-12-30T16:46:00+00:00', state: 'fresh', reason: null, freshness_bound_seconds: 45 };
const UNKNOWN = { as_of: null, state: 'unknown', reason: 'no task id', freshness_bound_seconds: 1200 };
const CARD = { id: 7, title: 'task 7', status: 'pending' };

const ROW_DEFAULTS = {
  level: 2, status: 'pending', category: 'design_concern', worktree: null, dedupe_count: 3,
  resolution: 'none yet', card: null, envelope_ix: 1,
};

function views(count) {
  return { queue_pending: { value: count, ...FRESH } };
}

function queue(id, rows, tables = {}) {
  return {
    id,
    label: id.slice(1),
    kind: 'orchestrator',
    summary: { by_status: { pending: rows.length }, skipped_count: 1 },
    skipped: [{ path: 'esc-bad.json', error: 'Expecting value' }],
    escalations: rows,
    views: views(rows.length),
    row_defaults: structuredClone(ROW_DEFAULTS),
    card_envelopes: [structuredClone(FRESH), structuredClone(UNKNOWN)],
    ...tables,
  };
}

function compactBlock() {
  return {
    subsections: [
      queue('/alpha', [
        { id: 'esc-7-1', summary: 'on a known task', card: structuredClone(CARD), envelope_ix: 0 },
        { id: 'esc-x-1', summary: 'on no task' },
        {
          id: 'esc-x-2', summary: 'off every default',
          level: 0, status: '', category: null, worktree: '/w', dedupe_count: false, resolution: null,
        },
      ]),
      queue('/beta', [], { row_defaults: {}, card_envelopes: [] }),
    ],
    summary: { by_status: { pending: 3 }, skipped_count: 2 },
    views: views(3),
  };
}

function expandedRows() {
  return expandEscalations(compactBlock()).subsections[0].escalations;
}

test('a row gets back the defaulted keys it omits, and its task from its own card and envelope_ix', () => {
  assert.deepEqual(expandedRows()[0], {
    id: 'esc-7-1', summary: 'on a known task',
    level: 2, status: 'pending', category: 'design_concern', worktree: null, dedupe_count: 3,
    resolution: 'none yet',
    task: { value: CARD, ...FRESH },
  });
});

test('a row omitting card and envelope_ix takes its task from row_defaults', () => {
  assert.deepEqual(expandedRows()[1].task, { value: null, ...UNKNOWN });
});

test("a row's own value wins over its default, null, 0, false and '' included", () => {
  const { level, status, category, worktree, dedupe_count: dedupes, resolution } = expandedRows()[2];

  assert.deepEqual([level, status, category, worktree, dedupes, resolution], [0, '', null, '/w', false, null]);
});

test('no wire table and no wire row key survives the expansion', () => {
  for (const sub of expandEscalations(compactBlock()).subsections) {
    assert.ok(!('row_defaults' in sub) && !('card_envelopes' in sub), sub.id);
    for (const row of sub.escalations) assert.ok(!('card' in row) && !('envelope_ix' in row), row.id);
  }
});

test('everything but the rows and the tables passes through unchanged', () => {
  const wire = compactBlock();
  const expanded = expandEscalations(wire);

  assert.deepEqual([expanded.summary, expanded.views], [wire.summary, wire.views]);
  expanded.subsections.forEach((sub, ix) => {
    const { escalations, ...rest } = sub;
    const { escalations: wireRows, row_defaults: defaults, card_envelopes: envelopes, ...wireRest } = wire.subsections[ix];
    assert.deepEqual(rest, wireRest);
  });
  assert.deepEqual(expanded.subsections[1].escalations, []);
});

test('the input is not mutated', () => {
  const wire = compactBlock();
  expandEscalations(wire);

  assert.deepEqual(wire, compactBlock());
});

function refusal(mutate) {
  const wire = compactBlock();
  mutate(wire);
  try {
    expandEscalations(wire);
  } catch (err) {
    assert.ok(err instanceof Error);
    return err.message;
  }
  return assert.fail('the wire was expanded');
}

test('subsections that is not an array is refused', () => {
  for (const bad of [undefined, null, {}, 'alpha']) {
    assert.match(refusal(wire => { wire.subsections = bad; }), /subsections/);
  }
});

test('a subsection without a usable table is refused naming the subsection', () => {
  for (const [table, bads] of [
    ['row_defaults', [undefined, null, [], 'pending']],
    ['card_envelopes', [undefined, null, {}, 'fresh']],
  ]) {
    for (const bad of bads) {
      const message = refusal(wire => { wire.subsections[1][table] = bad; });
      assert.ok(message.includes('"/beta"') && message.includes(table), message);
    }
  }
});

test('an envelope_ix that indexes no envelope is refused naming the row', () => {
  for (const bad of [undefined, null, '0', 0.5, -1, 2]) {
    const message = refusal(wire => { wire.subsections[0].escalations[0].envelope_ix = bad; });
    assert.ok(message.includes('"esc-7-1"') && message.includes('envelope_ix'), message);
  }

  const missing = refusal(wire => { delete wire.subsections[0].row_defaults.envelope_ix; });
  assert.ok(missing.includes('"esc-x-1"') && missing.includes('envelope_ix'), missing);
});
