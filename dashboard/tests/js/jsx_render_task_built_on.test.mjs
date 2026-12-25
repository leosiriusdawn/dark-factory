// tab_tasks.jsx::TaskDetail's 'Built on' section (task 12593): a row's
// queued_work facet — the attempts a start on queued work is built on, the
// sealed holders of its files, and what it waits on at merge entry
// (plans/start-on-queued-work-prd.md sections 5.2 and 5.6) — and its absence
// when the row carries none.
//
// The window/act/locator plumbing it shares with the other render suites is
// _render_helpers.mjs.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { openWindow, taskDetailOf } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  orchestratorRow,
  projectRow,
  receiptsFor,
  taskCensus,
  taskRow,
  tasksSnapshotEntry,
} from './wire_fixtures.mjs';

const PROJECT = 'p';
const TAB_PROPS = { projectFilter: [], search: '' };

const EDGE = { task_id: '41', attempt: 3, kind: 'lock', state: 'sealed' };
const BUILT_ON_ROW = taskRow({
  id: `${PROJECT}/T-42`,
  project: PROJECT,
  title: 'a start on queued work',
  queued_work: { built_on: [EDGE], sealed_holders: { 'f.py': ['41'] }, merge_entry_wait: [EDGE] },
});
const PLAIN_ROW = taskRow({ id: `${PROJECT}/T-43`, project: PROJECT, title: 'an ordinary start', queued_work: null });

function seedRows(window, rows) {
  const counts = {};
  for (const row of rows) counts[row.status] = (counts[row.status] ?? 0) + 1;
  seedDashboardData(window, {
    ORCHESTRATORS: [orchestratorRow({ pid: 1, project: PROJECT, running: true })],
    PROJECTS: [projectRow(PROJECT)],
    TASKS_SNAPSHOT: {
      [PROJECT]: tasksSnapshotEntry(rows, taskCensus(counts, window.DF_TASK_VOCAB)),
    },
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ORCHESTRATORS', 'TASKS_SNAPSHOT']),
  });
}

function builtOnLabel(detail) {
  return [...detail.querySelectorAll('.section-lbl')].find(el => el.textContent.startsWith('Built on'));
}

test("tab_tasks.jsx::TaskDetail draws a 'Built on' section from the row's queued_work", t => {
  const harness = openWindow(t);
  seedRows(harness.window, [BUILT_ON_ROW, PLAIN_ROW]);
  const detail = taskDetailOf(harness, BUILT_ON_ROW, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the built-on task');

  const label = builtOnLabel(detail);
  assert.ok(label, "the detail pane has no 'Built on' section");
  const chips = [...label.nextElementSibling.querySelectorAll('.chip')];
  assert.equal(chips.length, 1, 'one chip per edge');
  for (const part of ['41', 'attempt 3', 'lock', 'sealed']) {
    assert.ok(chips[0].textContent.includes(part), `the edge chip '${chips[0].textContent}' does not name ${part}`);
  }

  const holders = [...detail.querySelectorAll('[data-testid="queued-work-sealed-holders"]')];
  assert.deepEqual(holders.map(line => line.textContent), ['f.py: sealed by 41']);

  const wait = detail.querySelector('[data-testid="queued-work-merge-entry-wait"]');
  assert.ok(wait, "the detail pane has no 'Waits at merge entry on' line");
  assert.ok(wait.textContent.startsWith('Waits at merge entry on'), wait.textContent);
  assert.ok(wait.textContent.includes('41') && wait.textContent.includes('attempt 3'), wait.textContent);
});

test("tab_tasks.jsx::TaskDetail draws no 'Built on' section for a row whose queued_work is null", t => {
  const harness = openWindow(t);
  seedRows(harness.window, [BUILT_ON_ROW, PLAIN_ROW]);
  const detail = taskDetailOf(harness, PLAIN_ROW, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the ordinary task');

  assert.equal(builtOnLabel(detail), undefined);
  assert.equal(detail.querySelector('[data-testid="queued-work-merge-entry-wait"]'), null);
});
