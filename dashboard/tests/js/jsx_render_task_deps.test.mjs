// The dependency chips' render seam: rows ship each dep as {id, done}, and both
// chip sites — tab_tasks.jsx::TaskDetail's 'Depends on' chips and tabs.jsx::
// OrchTab's Deps cell — must title it from the dep's own row through
// task_row_cells.js::titledDeps. Every expected value comes from calling that
// helper, never from the render's own literals.
//
// A file of its own because its subject is one seam, the dependency chips, and
// both of its sites; the window/act/locator plumbing it shares with the other
// render suites is _render_helpers.mjs.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { graphNode, openWindow, orchTaskRow, taskDetailOf } from './_render_helpers.mjs';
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

const DEP_ROW = taskRow({ id: `${PROJECT}/T-1`, project: PROJECT, title: 'alpha dep title' });
const NO_ROW_DEP_ID = `${PROJECT}/T-999`;
// Wire-shaped deps: neither entry carries a title.
const DEPENDENT_ROW = taskRow({
  id: `${PROJECT}/T-2`,
  project: PROJECT,
  title: 'beta dependent',
  deps: [{ id: DEP_ROW.id, done: false }, { id: NO_ROW_DEP_ID, done: true }],
});
const ROWS = [DEP_ROW, DEPENDENT_ROW];

function seedRows(window, rows = ROWS) {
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

// The same pair with the dep in the backlog view: a view that filters it out
// must still title its chip, as the server's same-project titling did.
const BACKLOG_DEP_ROW = { ...DEP_ROW, status: 'pending' };
const BACKLOG_ROWS = [BACKLOG_DEP_ROW, DEPENDENT_ROW];

// The dependent row's deps as titledDeps titles them from the seeded rows,
// checked to be the case this file tests: one dep titled from its row, one
// with no row to title it.
function expectedDeps(window, rows = ROWS) {
  const deps = window.DF_TASK_ROW_CELLS.titledDeps(DEPENDENT_ROW, new Map(rows.map(row => [row.id, row])));
  const [titled, untitled] = deps;
  assert.equal(titled.title, DEP_ROW.title, 'titledDeps did not title the dep from its row, so this fixture tests nothing');
  assert.equal(untitled.title, '', 'titledDeps titled a dep with no row, so this fixture tests nothing');
  return deps;
}

function dependsOnChips(detail) {
  const label = [...detail.querySelectorAll('.section-lbl')].find(el => el.textContent.startsWith('Depends on'));
  assert.ok(label, "the detail pane has no 'Depends on' section");
  return [...label.nextElementSibling.querySelectorAll('.chip')];
}

test("tab_tasks.jsx::TaskDetail titles each 'Depends on' chip from the dep's own row", t => {
  const harness = openWindow(t);
  const { window } = harness;
  seedRows(window);
  const detail = taskDetailOf(harness, DEPENDENT_ROW, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the dependent task');
  const { taskId } = window.DF_SHELL;

  const chips = dependsOnChips(detail);
  assert.deepEqual(
    chips.map(chip => ({ text: chip.textContent, title: chip.title })),
    expectedDeps(window).map(dep => ({
      text: dep.title ? `${taskId(dep.id)} · ${dep.title}` : taskId(dep.id),
      title: dep.title,
    })),
  );
});

test("tabs.jsx::OrchTab titles the Deps-cell chip from the dep's own row", t => {
  const harness = openWindow(t);
  const { window } = harness;
  seedRows(window);
  const { container } = harness.mount(window.DF_TABS.OrchTab, TAB_PROPS);
  const row = orchTaskRow(window, container, DEPENDENT_ROW);
  assert.ok(row, 'the dependent task never reached the Orchestrators table');

  const [titled] = expectedDeps(window);
  const idText = window.DF_SHELL.taskId(titled.id);
  const chip = [...row.querySelectorAll('.chip')].find(candidate => candidate.textContent === idText);
  assert.ok(chip, "the dependent row's Deps cell draws no chip for the titled dep");
  assert.equal(chip.title, `${titled.id}: ${titled.title} (incomplete)`);
});

test("tabs.jsx::OrchTab titles a Deps-cell chip whose dep is outside the shown view", t => {
  const harness = openWindow(t);
  const { window } = harness;
  seedRows(window, BACKLOG_ROWS);
  const { container } = harness.mount(window.DF_TABS.OrchTab, TAB_PROPS);
  assert.equal(orchTaskRow(window, container, BACKLOG_DEP_ROW), undefined,
    'the backlog dep reached the default in-flight view, so this case tests nothing');
  const row = orchTaskRow(window, container, DEPENDENT_ROW);
  assert.ok(row, 'the dependent task never reached the Orchestrators table');

  const [titled] = expectedDeps(window, BACKLOG_ROWS);
  const idText = window.DF_SHELL.taskId(titled.id);
  const chip = [...row.querySelectorAll('.chip')].find(candidate => candidate.textContent === idText);
  assert.ok(chip, "the dependent row's Deps cell draws no chip for the backlog dep");
  assert.equal(chip.title, `${titled.id}: ${titled.title} (incomplete)`);
});

test("tab_tasks.jsx::TaskDetail titles a 'Depends on' chip whose dep is outside the shown views", t => {
  const harness = openWindow(t);
  const { window } = harness;
  window.localStorage.setItem('df.tasks.views', JSON.stringify({ in_flight: true, backlog: false, terminal: false }));
  seedRows(window, BACKLOG_ROWS);
  const detail = taskDetailOf(harness, DEPENDENT_ROW, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the dependent task');
  assert.equal(graphNode(window.document, BACKLOG_DEP_ROW), undefined,
    'the backlog dep reached the in-flight-only graph, so this case tests nothing');
  const { taskId } = window.DF_SHELL;

  const [titled] = expectedDeps(window, BACKLOG_ROWS);
  const [chip] = dependsOnChips(detail);
  assert.deepEqual({ text: chip.textContent, title: chip.title },
    { text: `${taskId(titled.id)} · ${titled.title}`, title: titled.title });
});
