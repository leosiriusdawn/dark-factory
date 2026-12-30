// The "Recent verifies" panel's render seams (merge_verifies.jsx::RecentVerifiesPanel):
// the served verifies Datum must reach the DOM as merge_queue.js decides it.
// The real .jsx renders in a jsdom window (dom_harness.mjs); every expected
// value comes from calling the merge_queue.js helper itself, never from source
// text. The panel's placement inside MergeTab is pinned in
// jsx_render_merge.test.mjs.
//
// A separate file because its subject is one module; each file pays the Babel
// compile once, in its own process.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { metaOf, openWindow, panelTitled, view } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  mergeQueueBlock,
  mergeVerifyRow,
  receiptsFor,
  recentVerifiesValue,
  verdictVoidRow,
  verifyCancelRow,
  wireDatum,
} from './wire_fixtures.mjs';

const PROJECT = 'p';
const ECHO = Object.freeze({ requested: '7d', served: '7d', days: 7 });
const UNREAD = 'the merge verifies could not be read from runs.db at /x/runs.db: OperationalError: boom';

// Mounts the panel over the served Datum exactly as MergeTab hands it over:
// read once through merge_queue.js::projectVerifies.
function mountPanel(t, verifies) {
  const harness = openWindow(t);
  seedDashboardData(harness.window, {
    MERGE_QUEUE: { [PROJECT]: { ...mergeQueueBlock({ bucketMinutes: 60 }), verifies } },
    __receipt: receiptsFor(harness.window.DF_DATA_LOADER, ['MERGE_QUEUE']),
  });
  const datum = harness.window.DF_MERGE_QUEUE.projectVerifies(harness.window.DF_DATA, PROJECT);
  const { container } = harness.mount(
    harness.window.DF_MERGE_VERIFIES.RecentVerifiesPanel, { verifies: datum, echo: ECHO },
  );
  return { harness, container, datum, panel: panelTitled(container, 'Recent verifies') };
}

function headReading(panel) {
  return metaOf(panel).querySelector('span');
}

function cellTexts(row) {
  return [...row.querySelectorAll('td')].map(cell => cell.textContent);
}

function subTable(panel, title) {
  return [...panel.querySelectorAll('[data-testid="verify-subtable"]')]
    .find(section => section.querySelector('.subtable-title').textContent === title);
}

const BUSY = recentVerifiesValue({
  rows: [
    mergeVerifyRow({
      taskId: '7', timestamp: '2026-10-14T09:55:00+00:00', passed: false, durationMs: 600000,
      runnerReason: 'prefer_remote_free', baseRelation: 'stacked', chainItems: 3, deep: true,
      members: ['7', '3', '5'], chainId: 'chain-9',
    }),
    mergeVerifyRow({
      taskId: '8', timestamp: '2026-11-01T09:00:00+00:00', runner: 'local', runnerReason: null,
      baseRelation: null, chainItems: 2, deep: true, members: null, membersReading: 'before_9908',
    }),
    mergeVerifyRow({ taskId: '9', timestamp: '2026-10-14T08:00:00+00:00', durationMs: 42000 }),
  ],
  total: 63,
  cancelled: [verifyCancelRow({ taskId: '5', timestamp: '2026-10-14T07:00:00+00:00', fraction: 0.42 })],
  cancelledTotal: 4,
  voided: [verdictVoidRow({ taskId: '6', timestamp: '2026-10-14T06:00:00+00:00', verifyElapsedMs: 4000 })],
});

test('merge_verifies.jsx::RecentVerifiesPanel reads its head off verifiesReading', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const { verifiesReading } = harness.window.DF_MERGE_QUEUE;

  const expected = view(harness.window, datum, verifiesReading).text;
  assert.equal(expected, '63 verifies · 4 cancelled · 1 voided');
  assert.equal(headReading(panel).textContent, expected);
});

test('merge_verifies.jsx::RecentVerifiesPanel renders one row per recentVerifyRows entry, in column order', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const { recentVerifyRows } = harness.window.DF_MERGE_QUEUE;
  const { fmtDateTime } = harness.window.DF_SHELL;

  const expected = recentVerifyRows(datum);
  const rows = [...panel.querySelectorAll('tr[data-testid="recent-verify-row"]')];
  assert.equal(rows.length, expected.length);
  rows.forEach((row, i) => {
    const v = expected[i];
    assert.deepEqual(cellTexts(row), [
      v.taskId, v.outcomeText, v.runnerText, v.reasonText, v.baseText, v.itemsText,
      v.membersText, v.chainIdText, v.durationText, fmtDateTime(v.at),
    ]);
  });
  assert.equal(cellTexts(rows[1])[6], 'members unknown (before 9908)');
});

test('merge_verifies.jsx::RecentVerifiesPanel captions the verify table with recentMergesCaption', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const { verifyTableTotals } = harness.window.DF_MERGE_QUEUE;
  const { recentMergesCaption } = harness.window.DF_WINDOW_CHIP;

  const { verifies } = verifyTableTotals(datum);
  const caption = metaOf(panel).querySelector('[data-testid="verify-caption"]');
  assert.equal(caption.textContent, recentMergesCaption(verifies.shown, verifies.total, ECHO));
});

test('merge_verifies.jsx::RecentVerifiesPanel lists cancelled verifies and voided verdicts with their captions', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const { cancelledVerifyRows, voidedVerdictRows, verifyTableTotals } = harness.window.DF_MERGE_QUEUE;
  const { recentMergesCaption } = harness.window.DF_WINDOW_CHIP;
  const { fmtDateTime } = harness.window.DF_SHELL;
  const totals = verifyTableTotals(datum);

  const cancelled = subTable(panel, 'Cancelled verifies');
  const [cancel] = cancelledVerifyRows(datum);
  const cancelRows = [...cancelled.querySelectorAll('tr[data-testid="cancelled-verify-row"]')];
  assert.equal(cancelRows.length, 1);
  assert.deepEqual(cellTexts(cancelRows[0]), [
    cancel.taskId, cancel.causeText, cancel.hostText, cancel.elapsedText, cancel.fractionText,
    fmtDateTime(cancel.at),
  ]);
  assert.equal(
    cancelled.querySelector('.subtable-caption').textContent,
    recentMergesCaption(totals.cancelled.shown, totals.cancelled.total, ECHO),
  );

  const voided = subTable(panel, 'Voided verdicts');
  const [voidRow] = voidedVerdictRows(datum);
  const voidRows = [...voided.querySelectorAll('tr[data-testid="voided-verdict-row"]')];
  assert.equal(voidRows.length, 1);
  assert.deepEqual(cellTexts(voidRows[0]), [
    voidRow.taskId, voidRow.itemCommitText, voidRow.killerSiteText, voidRow.verifyElapsedText,
    voidRow.chainIdText, fmtDateTime(voidRow.at),
  ]);
  assert.equal(
    voided.querySelector('.subtable-caption').textContent,
    recentMergesCaption(totals.voided.shown, totals.voided.total, ECHO),
  );
});

test('merge_verifies.jsx::RecentVerifiesPanel draws no sub-table for a list with nothing in the window', t => {
  const { panel } = mountPanel(t, wireDatum(recentVerifiesValue({ rows: [mergeVerifyRow()] })));

  assert.equal(panel.querySelectorAll('[data-testid="verify-subtable"]').length, 0);
  assert.equal(panel.querySelectorAll('tr[data-testid="recent-verify-row"]').length, 1);
});

test('merge_verifies.jsx::RecentVerifiesPanel reads an unknown Datum as a dash carrying the reason, with no row', t => {
  const unknown = wireDatum(null, { as_of: null, state: 'unknown', reason: UNREAD });
  const { harness, panel } = mountPanel(t, unknown);
  const { EM_DASH } = harness.window.DF_DATUM;

  assert.equal(headReading(panel).textContent, EM_DASH);
  assert.equal(headReading(panel).title, UNREAD);
  assert.equal(panel.querySelectorAll('tbody tr').length, 0);
  assert.equal(metaOf(panel).querySelector('[data-testid="verify-caption"]'), null);
});
