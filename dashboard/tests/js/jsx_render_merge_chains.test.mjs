// The "Verifying now" panel's render seams (merge_chains.jsx::VerifyingNowPanel):
// the live verifying_now reading must reach the DOM as merge_queue.js decides
// it. The real .jsx renders in a jsdom window (dom_harness.mjs); every expected
// value comes from calling the merge_queue.js helper itself, never from source
// text. The panel's placement inside MergeTab, and the "in flight ↑" column it
// shares its Datum with, are pinned in jsx_render_merge.test.mjs.
//
// A separate file because its subject is one module; each file pays the Babel
// compile once, in its own process.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { openWindow, panelTitled } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  chainLink,
  chainOf,
  mergeQueueBlock,
  receiptsFor,
  verifyRow,
  verifyingNowValue,
  wireDatum,
} from './wire_fixtures.mjs';

const PROJECT = 'p';
const BASE_SHA = '3264e904528b5c728fbe8f23ddf0e5f2eaae8e66';
const TIP_SHA = 'd8e580472bbd2639b29fe07238bb24c4624e348e';
const PREDATES = 'orchestrator predates task 5371: its get_merge_queue reply has no restart_drain';

// Mounts the panel over the served Datum exactly as MergeTab hands it over:
// read once through merge_queue.js::projectVerifyingNow.
function mountPanel(t, verifyingNow) {
  const harness = openWindow(t);
  seedDashboardData(harness.window, {
    MERGE_QUEUE: { [PROJECT]: mergeQueueBlock({ bucketMinutes: 60, verifyingNow }) },
    __receipt: receiptsFor(harness.window.DF_DATA_LOADER, ['MERGE_QUEUE']),
  });
  const datum = harness.window.DF_MERGE_QUEUE.projectVerifyingNow(harness.window.DF_DATA, PROJECT);
  const { container } = harness.mount(harness.window.DF_MERGE_CHAINS.VerifyingNowPanel, { verifying_now: datum });
  return { harness, container, datum, panel: panelTitled(container, 'Verifying now') };
}

function headReading(panel) {
  return panel.querySelector('.panel-head .meta > span');
}

function cellTexts(row) {
  return [...row.querySelectorAll('td')].map(cell => cell.textContent);
}

function linkTexts(row) {
  return [...row.querySelectorAll('[data-testid="chain-link"]')].map(link => [
    link.querySelector('.link-task').textContent, link.querySelector('.link-flag').textContent,
  ]);
}

const BUSY = verifyingNowValue({
  verifies: [
    verifyRow({
      taskId: '14669', host: 'verify-trial', startedAt: '2026-10-14T09:55:00+00:00',
      deadlineAt: '2026-10-14T11:55:00+00:00', baseMainSha: BASE_SHA,
      chain: chainOf({
        ownerTaskId: '14669', tip: TIP_SHA, secondsLeft: 6948,
        links: [chainLink('10621', 'live'), chainLink('30003', 'no_live_request')],
      }),
    }),
    verifyRow({ taskId: '777', kind: 'dispatching', host: null, chain: chainOf({ ownerTaskId: '777' }) }),
  ],
  held: [chainOf({ ownerTaskId: '9', links: [chainLink('10', 'live')] })],
});

test('merge_chains.jsx::VerifyingNowPanel reads its head off verifyingNowReading', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const { verifyingNowReading } = harness.window.DF_MERGE_QUEUE;
  const { datumView } = harness.window.DF_DATUM;

  const expected = datumView(datum, { format: verifyingNowReading }).text;
  assert.equal(expected, '2 verifying · 1 held without a verify');
  assert.equal(headReading(panel).textContent, expected);
});

test('merge_chains.jsx::VerifyingNowPanel renders one row per verifyRows entry, in order', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const { verifyRows } = harness.window.DF_MERGE_QUEUE;
  const { fmtDateTime } = harness.window.DF_SHELL;

  const expected = verifyRows(datum);
  const rows = [...panel.querySelectorAll('tbody tr[data-testid="verify-row"]')];
  assert.equal(rows.length, expected.length);
  rows.forEach((row, i) => {
    const view = expected[i];
    const cells = cellTexts(row);
    assert.deepEqual(cells.slice(0, 6), [
      view.taskId, view.kind, view.hostText, view.ageText, fmtDateTime(view.deadlineAt), view.baseText,
    ]);
    assert.equal(row.querySelector('.chain-text').textContent, view.chainText);
    assert.deepEqual(linkTexts(row), view.links.map(link => [link.taskId, link.text]));
  });
  assert.equal(expected[1].hostText, 'host —, dispatching');
  assert.equal(expected[1].chainText, 'building');
});

test('merge_chains.jsx::VerifyingNowPanel titles a flagged link with the helper\'s limit', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const [first] = harness.window.DF_MERGE_QUEUE.verifyRows(datum);

  const links = [...panel.querySelector('tbody tr[data-testid="verify-row"]').querySelectorAll('[data-testid="chain-link"]')];
  assert.equal(links[1].title, first.links[1].title);
  assert.ok(links[1].title.length > 0, 'the no-live-request flag must state its limit');
  assert.equal(links[0].title, '', 'a live link carries no flag, so no limit');
});

test('merge_chains.jsx::VerifyingNowPanel lists a reservation held without a verify', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(BUSY));
  const [held] = harness.window.DF_MERGE_QUEUE.heldRows(datum);

  const rows = [...panel.querySelectorAll('tbody tr[data-testid="held-row"]')];
  assert.equal(rows.length, 1);
  assert.equal(rows[0].querySelector('td').textContent, held.ownerTaskId);
  assert.equal(rows[0].querySelector('.chain-text').textContent, held.chainText);
  assert.deepEqual(linkTexts(rows[0]), held.links.map(link => [link.taskId, link.text]));
});

test('merge_chains.jsx::VerifyingNowPanel shows a link landing under a finalizing owner', t => {
  const landing = verifyingNowValue({
    verifies: [verifyRow({
      taskId: '1', kind: 'finalizing',
      chain: chainOf({ ownerTaskId: '1', tip: TIP_SHA, links: [chainLink('2', 'landing')] }),
    })],
  });
  const { harness, panel, datum } = mountPanel(t, wireDatum(landing));
  const [row] = harness.window.DF_MERGE_QUEUE.verifyRows(datum);

  assert.equal(row.links[0].text, 'landing');
  assert.deepEqual(linkTexts(panel.querySelector('tbody tr[data-testid="verify-row"]')), [['2', 'landing']]);
});

test('merge_chains.jsx::VerifyingNowPanel reads an idle lane as nothing verifying, with no row', t => {
  const { harness, panel, datum } = mountPanel(t, wireDatum(verifyingNowValue()));
  const { verifyingNowReading } = harness.window.DF_MERGE_QUEUE;
  const { datumView } = harness.window.DF_DATUM;

  assert.equal(headReading(panel).textContent, datumView(datum, { format: verifyingNowReading }).text);
  assert.equal(headReading(panel).textContent, 'nothing verifying');
  assert.equal(panel.querySelectorAll('tbody tr').length, 0);
});

test('merge_chains.jsx::VerifyingNowPanel reads an unknown reading as a dash carrying the reason, with no row', t => {
  const unknown = wireDatum(null, { as_of: null, state: 'unknown', reason: PREDATES });
  const { harness, panel } = mountPanel(t, unknown);
  const { EM_DASH } = harness.window.DF_DATUM;

  assert.equal(headReading(panel).textContent, EM_DASH);
  assert.equal(headReading(panel).title, PREDATES);
  assert.equal(panel.querySelectorAll('tbody tr').length, 0);
});
