// The Overview tab, the Orchestrators tab and the app chrome (the topbar's
// stat pills and the rail's counts), rendered in a jsdom window
// (dom_harness.mjs). Every expected value is taken from the shipped readers'
// public globals (DF_TASK_SNAPSHOT, DF_MEMORY_READINGS, DF_SPEND_READINGS,
// DF_SYSTEM_HEALTH, DF_RUNTIME_FMT, DF_ORCH_FILTER, DF_DATUM, DF_SPARK_PATH)
// over the seeded DF_DATA, never from script text.
//
// The censuses seeded here count more tasks than their projects list rows,
// and differ from project to project, so a count taken from the rows, from
// an orchestrator field or from the wrong project cannot match the reading.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';

import {
  allowAsyncAct,
  click,
  openContainingWindow,
  openWindow,
  orchTaskRow,
  panelTitled,
  railButton,
  settle,
  statTile,
  stubFetch,
  styledColor,
} from './_render_helpers.mjs';
import { REDUX_DIR } from './_served_bundle.mjs';
import { buildDashboardWindow, seedDashboardData } from './dom_harness.mjs';
import {
  burndownBlock,
  burndownProjectBlock,
  costsPayload,
  escalationRow,
  escalationsPayload,
  memoryOps,
  memoryStatus,
  orchestratorRow,
  projectRow,
  receiptsFor,
  taskCensus,
  taskRow,
  tasksSnapshotEntry,
  wireDatum,
  writeQueueValue,
} from './wire_fixtures.mjs';

const PA = 'pa';
const PB = 'pb';

// ── Shared fixtures ───────────────────────────────────────────────────────

// A readSource that serves every file as the harness does, except that
// `script` first deletes window[global]: the global is withheld from exactly
// that one script, so a refusal to load is attributed to it.
function withholding(script, global) {
  return src => {
    const source = fs.readFileSync(path.join(REDUX_DIR, src), 'utf8');
    return src === script ? `delete window.${global};\n${source}` : source;
  };
}

// A window that did load is closed before the assertion fails, or its timers
// would keep the test process alive.
function assertRefusesToLoad(script, global) {
  let thrown = null;
  try {
    buildDashboardWindow({ readSource: withholding(script, global) }).close();
  } catch (err) {
    thrown = err;
  }
  assert.ok(thrown, `${script} loaded without window.${global}: it must fail loudly rather than load on a fallback`);
  assert.ok(
    thrown instanceof Error && thrown.message.startsWith(`${script}:`) && thrown.message.includes('TypeError'),
    `the build must fail in ${script} with a TypeError: ${thrown}`,
  );
}

// Two projects' censuses, each counting more tasks than its project lists
// rows, and unequal to each other. The fleet's shares (58/26/16%) and each
// project's are exact, so a width reads back as the share it was set from.
function fleetCensuses(vocab) {
  return {
    [PA]: taskCensus({ 'in-progress': 20, blocked: 4, pending: 10, done: 6 }, vocab),
    [PB]: taskCensus({ 'in-progress': 5, pending: 3, done: 2 }, vocab),
  };
}

// The running tile's history: not flat, and unlike every other member's, so a
// spark drawn from another member's series reads differently.
const RUNNING_HISTORY = [5, 1, 3];

const NO_PARITY_BREACH = { alarm: false, cap: null, peak: null, breachCount: 0 };

const WAL_ROW = {
  server: 'http://localhost:8002', store: 'tasks', ts: '2026-10-14T09:59:00+00:00', age_seconds: 60,
  busy: 0, log: 10, checkpointed: 10, detail: null, status: 'ok', reason: null,
};

// Graphiti up, Mem0 down with an error, a queue retrying one write, the WAL
// current over one store: a mix of tones, so no hard-coded verdict passes.
function mixedMemoryStatus() {
  return memoryStatus({
    graphiti: { connected: true, node_count: 12, edge_count: 30, episode_count: 4 },
    mem0: { connected: false, memory_count: 0, error: 'qdrant refused the connection' },
    queue: wireDatum(writeQueueValue({ pending: 2, retry: 1, parked: 0, dead: 0 })),
    wal: { status: 'ok', reason: null, rows: [WAL_ROW] },
    uptimeSeconds: 7200,
    startedAt: '2026-10-14T08:00:00+00:00',
  });
}

// An hourly window whose newest hour is 120 ops (2.0 ops/min).
function measuredOps() {
  return memoryOps({
    labels: ['07:00', '08:00', '09:00'], reads: [30, 0, 90], writes: [20, 10, 20], other: [10, 0, 10],
    byOperation: [['search', 120], ['add_memory', 70]],
  });
}

// The Overview's data, as the polls would land it. `censuses` (a function of
// the vocabulary), `ops` and `memory` replace one part of the seed;
// `costs: null` leaves /costs undelivered (no COSTS key and no receipt for it).
function seedOverview(window, { censuses = fleetCensuses, ops, memory, costs } = {}) {
  const vocab = window.DF_TASK_VOCAB;
  const census = censuses(vocab);
  const patch = {
    ORCHESTRATORS: [
      orchestratorRow({ pid: 1, project: PA, running: true }),
      orchestratorRow({ pid: 2, project: PB, running: false }),
    ],
    PROJECTS: [projectRow(PA), projectRow(PB)],
    TASKS_SNAPSHOT: {
      [PA]: tasksSnapshotEntry([taskRow({ id: '11', project: PA, status: 'in-progress' })], census[PA]),
      [PB]: tasksSnapshotEntry([taskRow({ id: '21', project: PB, status: 'pending' })], census[PB]),
    },
    TASKS_PROJECT_COUNT: 2,
    BURNDOWN: { ...burndownBlock(vocab, RUNNING_HISTORY.length, NO_PARITY_BREACH), in_progress: RUNNING_HISTORY },
    MEMORY_STATUS: memory ?? mixedMemoryStatus(),
    MEMORY_OPS: ops ?? measuredOps(),
    ...(costs === null ? {} : { COSTS: costs ?? costsPayload({ today: 12.5, runs: 3 }) }),
  };
  const receipts = receiptsFor(window.DF_DATA_LOADER, [...Object.keys(patch), 'RECON_STATE']);
  seedDashboardData(window, { __receipt: receipts, ...patch });
}

function mountOverview(harness) {
  return harness.mount(harness.window.DF_OVERVIEW.OverviewTab, { paused: false }).container;
}

function seededOverview(t, arm) {
  const harness = openWindow(t);
  seedOverview(harness.window, arm);
  return { window: harness.window, container: mountOverview(harness) };
}

function view(window, datum, format) {
  return window.DF_DATUM.datumView(datum, { now: Date.now(), format });
}

// The `d` of a Sparkline's line: its last path, drawn over the area.
function sparkLine(tile) {
  const paths = tile.querySelectorAll('.spark svg path');
  return paths.length === 0 ? null : paths[paths.length - 1].getAttribute('d');
}

function metaOf(panel) {
  return panel.querySelector('.panel-head > .meta');
}

// ── OverviewTab ───────────────────────────────────────────────────────────

test('tab_overview.jsx::OverviewTab draws exactly its four KPI tiles, the census running tile among them', t => {
  const { window, container } = seededOverview(t);
  const runningTile = window.DF_TASK_SNAPSHOT.CENSUS_TILES.find(tile => tile.key === 'running');

  const labels = [...container.querySelectorAll('.kpi')].map(tile => tile.querySelector('.lbl').firstChild.textContent);

  assert.deepEqual(labels, ['Orchestrators running', runningTile.label, 'Memory ops / min', 'Spend (today)']);
  assert.ok(!labels.includes('Active tasks'));
});

test("the running tile reads the fleet census under its tile's reading, with the in_progress history", t => {
  const { window, container } = seededOverview(t);
  const { censusOver, CENSUS_TILES } = window.DF_TASK_SNAPSHOT;
  const D = window.DF_DATA;
  const runningTile = CENSUS_TILES.find(tile => tile.key === 'running');
  const expected = view(window, censusOver(D, null), runningTile.reading).text;
  assert.notEqual(expected, view(window, censusOver(D, [PA]), runningTile.reading).text,
    'precondition: the fleet reading differs from one project\'s');

  const tile = statTile(container, runningTile.label);

  assert.ok(tile.querySelector('.val').textContent.startsWith(expected), tile.querySelector('.val').textContent);
  assert.equal(tile.querySelectorAll('.unit').length, 0, 'the running tile carries no unit');
  assert.equal(tile.querySelector('.lbl').textContent, runningTile.label, 'the running tile carries no hint');
  assert.equal(sparkLine(tile), window.DF_SPARK_PATH.sparkPaths(D.BURNDOWN.in_progress, 100, 28).line);
  assert.notEqual(sparkLine(tile), window.DF_SPARK_PATH.sparkPaths(D.BURNDOWN.pending, 100, 28).line,
    'precondition: the in_progress spark differs from another member\'s');
});

function pipelineRows(panel) {
  return [...panel.querySelector('.panel-body').children].filter(row => !row.classList.contains('stack-bar'));
}

test("the Task pipeline's total, bar and view rows all read the one fleet census", t => {
  const { window, container } = seededOverview(t);
  const { censusOver, censusSegments, censusTotal, viewShareText, CENSUS_VIEWS } = window.DF_TASK_SNAPSHOT;
  const P = window.DF_CHARTS.PALETTE;
  const fleet = censusOver(window.DF_DATA, null);

  const panel = panelTitled(container, 'Task pipeline');

  assert.equal(metaOf(panel).textContent, view(window, fleet, censusTotal).text);
  const segments = Array.from(censusSegments(fleet));
  assert.deepEqual(
    [...panel.querySelectorAll('.stack-bar > span')].map(span => [span.style.width, span.style.background]),
    segments.map(segment => [`${segment.share}%`, styledColor(window, P[segment.tone])]),
  );
  const rows = pipelineRows(panel);
  assert.equal(rows.length, CENSUS_VIEWS.length);
  CENSUS_VIEWS.forEach((v, i) => {
    const [swatch, label, count, share] = rows[i].children;
    assert.equal(label.textContent, v.label);
    assert.equal(swatch.style.background, styledColor(window, P[v.tone]), v.key);
    assert.equal(count.textContent, view(window, fleet, v.count).text, v.key);
    assert.equal(share.textContent, view(window, fleet, viewShareText(v.key)).text, v.key);
  });
});

test('a measured empty census draws 0% shares and zero-width segments, never NaN', t => {
  const { window, container } = seededOverview(t, {
    censuses: vocab => ({ [PA]: taskCensus({}, vocab), [PB]: taskCensus({}, vocab) }),
  });
  const panel = panelTitled(container, 'Task pipeline');
  assert.equal(window.DF_TASK_SNAPSHOT.censusOver(window.DF_DATA, null).value.total, 0, 'precondition: a measured, empty census');

  const shares = pipelineRows(panel).map(row => row.children[3].textContent);
  const widths = [...panel.querySelectorAll('.stack-bar > span')].map(span => span.style.width);

  const zeros = Array.from(window.DF_TASK_SNAPSHOT.CENSUS_VIEWS, () => '0%');
  assert.deepEqual(shares, zeros);
  assert.deepEqual(widths, zeros);
  assert.ok(!panel.textContent.includes('NaN'), panel.textContent);
});

test("the Orchestrators panel draws six columns, each row's Terminal cell reading that project's census", t => {
  const { window, container } = seededOverview(t);
  const { projectCensus, terminalOfTotal } = window.DF_TASK_SNAPSHOT;
  const D = window.DF_DATA;

  const panel = panelTitled(container, 'Orchestrators · current work');
  const headers = [...panel.querySelectorAll('thead th')].map(th => th.textContent);
  const rows = [...panel.querySelectorAll('tbody tr')];

  assert.deepEqual(headers, ['Orch', 'Project', 'Modules', 'Terminal', '⏱', 'Updated']);
  assert.equal(rows.length, D.ORCHESTRATORS.length);
  const terminals = rows.map((row, i) => {
    const cells = row.querySelectorAll('td');
    assert.equal(cells.length, headers.length, `row ${i} has a cell per column`);
    const expected = view(window, projectCensus(D, D.ORCHESTRATORS[i].project), terminalOfTotal).text;
    assert.equal(cells[3].textContent, expected, D.ORCHESTRATORS[i].project);
    return cells[3].textContent;
  });
  assert.notEqual(terminals[0], terminals[1], 'precondition: the two projects read different censuses');
});

// The System health rows OverviewTab draws, as the public decisions answer
// them for D: each row's label, sub line, tooltip and verdict.
function expectedHealthRows(window) {
  const D = window.DF_DATA;
  const health = window.DF_SYSTEM_HEALTH;
  const { writeQueue, queueCountsText, queueHealth } = window.DF_MEMORY_READINGS;
  const queue = writeQueue(D);
  return [
    { l: 'Graphiti', ...health.graphitiHealth(D) },
    { l: 'Mem0', ...health.mem0Health(D) },
    { l: 'Taskmaster', ...health.taskStoreHealth(D) },
    { l: 'fused-memory', sub: `up ${window.DF_SHELL.fmtUptime(D.MEMORY_STATUS.uptime_seconds)}`, ...health.fusedMemoryHealth(D) },
    { l: 'Write queue', sub: view(window, queue, queueCountsText).text, ...queueHealth(queue) },
    { l: 'Reconciliation', ...health.reconHealth(D) },
    { l: 'SQLite WAL', ...health.walHealth(D) },
  ];
}

const HEALTH_ARMS = [
  { arm: 'the mixed seed', seed: window => seedOverview(window), mixed: true },
  { arm: 'a pre-fetch window with no receipts', seed: () => {}, mixed: false },
];

for (const { arm, seed, mixed } of HEALTH_ARMS) {
  test(`System health draws each row's sub line, tooltip and tone from the public decisions (${arm})`, t => {
    const harness = openWindow(t);
    const { window } = harness;
    seed(window);
    const container = mountOverview(harness);
    const { healthTone, healthSummary } = window.DF_SYSTEM_HEALTH;
    const expected = expectedHealthRows(window);
    if (mixed) assert.notEqual(healthSummary(expected), 'all ok', 'precondition: the mixed seed is not all ok');

    const panel = panelTitled(container, 'System health');
    const rows = [...panel.querySelector('.panel-body').children].filter(row => row.querySelector(':scope > .dot'));

    assert.deepEqual(rows.map(row => row.children[1].children[0].textContent), expected.map(row => row.l));
    expected.forEach((row, i) => {
      const [dot, text, badge] = rows[i].children;
      assert.equal(text.children[1].textContent, row.sub, `${row.l} sub`);
      assert.equal(rows[i].getAttribute('title'), row.title || null, `${row.l} title`);
      assert.equal(dot.className, `dot ${healthTone(row)}`, `${row.l} dot`);
      assert.equal(badge.className, `badge ${healthTone(row)}`, `${row.l} badge`);
      assert.equal(badge.textContent, healthTone(row), `${row.l} badge text`);
    });
    assert.equal(metaOf(panel).textContent, healthSummary(expected));
  });
}

const OPS_PER_MINUTE = ops => (ops / 60).toFixed(1);

test("the 'Memory ops / min' tile reads the newest served hour, over the served hourly totals", t => {
  const { window, container } = seededOverview(t);
  const D = window.DF_DATA;
  const reading = view(window, window.DF_MEMORY_READINGS.newestHourOps(D), OPS_PER_MINUTE);
  assert.equal(reading.text, '2.0', 'precondition: the newest hour is 120 ops');

  const tile = statTile(container, 'Memory ops / min');

  assert.ok(tile.querySelector('.val').textContent.startsWith(reading.text), tile.querySelector('.val').textContent);
  assert.equal(sparkLine(tile), window.DF_SPARK_PATH.sparkPaths(D.MEMORY_OPS.total, 100, 28).line);
});

test("an unmeasured window reads the 'Memory ops / min' tile as the hole, titled with its reason, and draws no spark", t => {
  const reason = 'the write journal is missing or could not be opened';
  const { window, container } = seededOverview(t, { ops: memoryOps({ unmeasured: reason }) });
  const reading = view(window, window.DF_MEMORY_READINGS.newestHourOps(window.DF_DATA), OPS_PER_MINUTE);
  assert.equal(reading.title, reason, 'precondition: the hole carries the served reason');

  const value = statTile(container, 'Memory ops / min').querySelector('.val');

  assert.ok(value.textContent.startsWith(reading.text), value.textContent);
  assert.equal(value.getAttribute('title'), reason);
  assert.equal(sparkLine(statTile(container, 'Memory ops / min')), null);
});

for (const { arm, ops } of [
  { arm: 'measured', ops: measuredOps },
  { arm: 'unmeasured', ops: () => memoryOps({ unmeasured: 'the write journal could not be read' }) },
]) {
  test(`the Activity timeline's caption states the served totals (${arm})`, t => {
    const { window, container } = seededOverview(t, { ops: ops() });
    const { opsTotals, opsCaption } = window.DF_MEMORY_READINGS;
    const reading = view(window, opsTotals(window.DF_DATA), opsCaption);

    const meta = metaOf(panelTitled(container, 'Activity timeline'));

    assert.equal(meta.textContent, reading.text);
    assert.equal(meta.querySelector('span').getAttribute('title'), reading.title || null);
  });
}

for (const { arm, costs, text, title } of [
  { arm: 'with the /costs receipt', costs: undefined, text: '$12.50', title: null },
  { arm: 'before /costs delivers', costs: null, text: '—', title: 'not yet fetched' },
]) {
  test(`the 'Spend (today)' tile reads today's spend through spendText (${arm})`, t => {
    const { window, container } = seededOverview(t, { costs });
    const { todaySpend, spendText } = window.DF_SPEND_READINGS;
    const reading = view(window, todaySpend(window.DF_DATA), spendText);
    assert.deepEqual([reading.text, reading.title], [text, title], 'precondition: the reading this arm stands for');

    const value = statTile(container, 'Spend (today)').querySelector('.val');

    assert.equal(value.textContent, reading.text);
    assert.equal(value.getAttribute('title'), reading.title || null);
  });
}

for (const { arm, response, badges } of [
  { arm: 'a failed /api/load', response: { ok: false, status: 503 }, badges: ['stale'] },
  { arm: 'an answered /api/load', response: { ok: true, status: 200, json: async () => ({}) }, badges: [] },
]) {
  test(`the Host load card shows a stale badge exactly when its poll failed (${arm})`, async t => {
    const harness = openWindow(t);
    const { window } = harness;
    allowAsyncAct(window);
    stubFetch(window, { '/api/load': response });
    const container = mountOverview(harness);
    await settle(window);

    const head = panelTitled(container, 'Host load').querySelector('.panel-head');

    assert.deepEqual([...head.querySelectorAll('.badge.stale')].map(badge => badge.textContent), badges);
  });
}

for (const global of ['DF_TASK_SNAPSHOT', 'DF_MEMORY_READINGS', 'DF_SPEND_READINGS', 'DF_SYSTEM_HEALTH']) {
  test(`tab_overview.jsx refuses to load without window.${global}`, () => {
    assertRefusesToLoad('tab_overview.jsx', global);
  });
}

// ── OrchTab ───────────────────────────────────────────────────────────────

const RUN_ROW_FIELDS = { loops: 0, attempts: 3, started: 12, lane: 'merge', phase: 'verify', lane_state: 'queued' };
const BARE_ROW_FIELDS = { loops: null, attempts: null, started: null, lane: null, phase: null, lane_state: null };

// pa lists two in-progress rows (one with every runtime field, one with none)
// and a pending one; pb lists only a pending row, so its default in-flight
// view lists nothing although its census counts in-flight tasks.
const ORCH_ROWS = {
  [PA]: [
    taskRow({ id: '11', project: PA, status: 'in-progress', ...RUN_ROW_FIELDS }),
    taskRow({ id: '12', project: PA, status: 'in-progress', ...BARE_ROW_FIELDS }),
    taskRow({ id: '13', project: PA, status: 'pending' }),
  ],
  [PB]: [taskRow({ id: '22', project: PB, status: 'pending' })],
};

function orchSnapshot(vocab) {
  const census = fleetCensuses(vocab);
  return {
    [PA]: tasksSnapshotEntry(ORCH_ROWS[PA], census[PA]),
    [PB]: tasksSnapshotEntry(ORCH_ROWS[PB], census[PB]),
  };
}

const ORCH_ROWS_DEFAULT = [
  orchestratorRow({ pid: 1, project: PA, running: true }),
  orchestratorRow({ pid: 2, project: PB, running: false }),
];

// pa's own running history differs from the aggregate's, so a tile drawing
// the wrong scope's spark reads differently.
const PA_RUNNING_HISTORY = [2, 6];

// OrchTab's data, as the polls would land it. `snapshot` (a function of the
// vocabulary) replaces TASKS_SNAPSHOT.
function seedOrchestrators(window, { orchestrators = ORCH_ROWS_DEFAULT, snapshot = orchSnapshot } = {}) {
  const vocab = window.DF_TASK_VOCAB;
  const projects = [...new Set(orchestrators.map(o => o.project))];
  const patch = {
    ORCHESTRATORS: orchestrators,
    PROJECTS: projects.map(projectRow),
    TASKS_SNAPSHOT: snapshot(vocab),
    BURNDOWN: { ...burndownBlock(vocab, RUNNING_HISTORY.length, NO_PARITY_BREACH), in_progress: RUNNING_HISTORY },
    BURNDOWN_BY_PROJECT: {
      [PA]: {
        ...burndownProjectBlock(vocab, PA_RUNNING_HISTORY.length, RUNNING_HISTORY.length, NO_PARITY_BREACH),
        in_progress: PA_RUNNING_HISTORY,
      },
      [PB]: burndownProjectBlock(vocab, RUNNING_HISTORY.length, RUNNING_HISTORY.length, NO_PARITY_BREACH),
    },
  };
  seedDashboardData(window, { __receipt: receiptsFor(window.DF_DATA_LOADER, Object.keys(patch)), ...patch });
}

function mountOrch(harness, projectFilter = []) {
  return harness.mount(harness.window.DF_TABS.OrchTab, { projectFilter, search: '' });
}

function seededOrch(t, { projectFilter, before = () => {}, ...seed } = {}) {
  const harness = openWindow(t);
  seedOrchestrators(harness.window, seed);
  before(harness.window);
  const handle = mountOrch(harness, projectFilter);
  return { harness, window: harness.window, container: handle.container, handle };
}

// The ProjectGroup of the one orchestrator of `project`.
function orchGroup(container, project) {
  const heads = [...container.querySelectorAll('.proj-head')].filter(head => head.querySelector('.name')?.textContent === project);
  assert.equal(heads.length, 1, `expected exactly one orchestrator group for ${project}`);
  return heads[0].closest('.panel');
}

// The census pips: the last pip per view in the group's summary.
function censusPips(window, group) {
  const pips = [...group.querySelectorAll('.proj-head .summary > .pip')];
  return pips.slice(pips.length - window.DF_TASK_SNAPSHOT.CENSUS_VIEWS.length);
}

function filterButtons(group) {
  return [...group.querySelectorAll('[aria-label="Task filter"] button')];
}

function filterButton(group, label) {
  const button = filterButtons(group).find(candidate => candidate.textContent.startsWith(`${label} · `));
  assert.ok(button, `no "${label}" filter button`);
  return button;
}

function emptyCells(group) {
  return [...group.querySelectorAll('tbody td.empty')];
}

const DEFAULT_ORCH_FILTER = { in_flight: true, backlog: false, terminal: false };

for (const { arm, projectFilter, scope } of [
  { arm: 'no project filter', projectFilter: [], scope: null },
  { arm: 'filtered to pa', projectFilter: [PA], scope: [PA] },
]) {
  test(`tabs.jsx::OrchTab's census tiles read censusOver over the filter's scope, with that scope's history (${arm})`, t => {
    const { window, container } = seededOrch(t, { projectFilter });
    const { censusOver, censusHistory, CENSUS_TILES } = window.DF_TASK_SNAPSHOT;
    const D = window.DF_DATA;
    const census = censusOver(D, scope);
    const other = censusOver(D, scope === null ? [PA] : null);

    const labels = [...container.querySelectorAll('.kpi')].map(tile => tile.querySelector('.lbl').firstChild.textContent);
    assert.deepEqual(labels, ['Orchestrators', ...Array.from(CENSUS_TILES, tile => tile.label)]);
    for (const tile of CENSUS_TILES) {
      const drawn = statTile(container, tile.label);
      assert.equal(drawn.querySelector('.val').textContent, view(window, census, tile.reading).text, tile.key);
      const history = censusHistory(D, scope, tile);
      const expected = history && history.length > 0 ? window.DF_SPARK_PATH.sparkPaths(history, 100, 28).line : null;
      assert.equal(sparkLine(drawn), expected, `${tile.key} spark`);
    }
    const running = CENSUS_TILES.find(tile => tile.key === 'running');
    assert.notEqual(view(window, census, running.reading).text, view(window, other, running.reading).text,
      'precondition: the two scopes read different numbers');
  });
}

test("each orchestrator's summary draws one pip per census view, reading that project's census", t => {
  const { window, container } = seededOrch(t);
  const { projectCensus, CENSUS_VIEWS } = window.DF_TASK_SNAPSHOT;
  const P = window.DF_CHARTS.PALETTE;
  const D = window.DF_DATA;

  const readings = [PA, PB].map(project => {
    const pips = censusPips(window, orchGroup(container, project));
    const census = projectCensus(D, project);
    assert.equal(pips.length, CENSUS_VIEWS.length);
    CENSUS_VIEWS.forEach((v, i) => {
      const expected = view(window, census, v.reading).text;
      assert.ok(pips[i].textContent.startsWith(expected), `${project} ${v.key}: ${pips[i].textContent}`);
      assert.equal(pips[i].querySelector('.pip-dot').style.background, styledColor(window, P[v.tone]), `${project} ${v.key}`);
    });
    return pips.map(pip => pip.textContent);
  });
  assert.notDeepEqual(readings[0], readings[1], 'two projects with different censuses read differently');
});

function progressOf(group) {
  const bar = group.querySelector('.stack-bar');
  return { header: bar.previousElementSibling.children[1], bar, legend: [...bar.nextElementSibling.children] };
}

for (const { arm, snapshot, header } of [
  { arm: 'a measured census', snapshot: orchSnapshot, header: null },
  {
    arm: 'a measured empty census',
    snapshot: vocab => ({ ...orchSnapshot(vocab), [PA]: tasksSnapshotEntry([], taskCensus({}, vocab)) }),
    header: '0/0',
  },
]) {
  test(`the Progress header, bar and legend read the project census (${arm})`, t => {
    const { window, container } = seededOrch(t, { snapshot });
    const { projectCensus, censusSegments, terminalOfTotal, CENSUS_VIEWS } = window.DF_TASK_SNAPSHOT;
    const P = window.DF_CHARTS.PALETTE;
    const census = projectCensus(window.DF_DATA, PA);

    const progress = progressOf(orchGroup(container, PA));

    assert.equal(progress.header.textContent, view(window, census, terminalOfTotal).text);
    if (header !== null) assert.equal(progress.header.textContent, header);
    assert.deepEqual(
      [...progress.bar.children].map(span => [span.style.width, span.style.background]),
      Array.from(censusSegments(census), segment => [`${segment.share}%`, styledColor(window, P[segment.tone])]),
    );
    assert.deepEqual(progress.legend.map(entry => entry.textContent), Array.from(CENSUS_VIEWS, v => view(window, census, v.reading).text));
  });
}

test('the Task filter buttons are the census views with their counts; only in-flight is on, and a flip is per orchestrator', t => {
  const { window, container } = seededOrch(t);
  const { projectCensus, CENSUS_VIEWS } = window.DF_TASK_SNAPSHOT;
  const D = window.DF_DATA;
  const buttonTexts = project => Array.from(CENSUS_VIEWS, v => `${v.label} · ${view(window, projectCensus(D, project), v.count).text}`);
  const pa = orchGroup(container, PA);
  const pb = orchGroup(container, PB);

  assert.deepEqual(filterButtons(pa).map(button => button.textContent), buttonTexts(PA));
  assert.deepEqual(filterButtons(pb).map(button => button.textContent), buttonTexts(PB));
  assert.deepEqual(filterButtons(pa).map(button => button.className), Array.from(CENSUS_VIEWS, v => (v.key === 'in_flight' ? 'on' : '')));
  assert.equal(orchTaskRow(window, pa, ORCH_ROWS[PA][2]) === undefined, true, 'the pending row is not listed by default');

  click(window, filterButton(pa, 'backlog'));

  assert.equal(filterButton(pa, 'backlog').className, 'on');
  assert.deepEqual(filterButtons(pb).map(button => button.className), Array.from(CENSUS_VIEWS, v => (v.key === 'in_flight' ? 'on' : '')));
  assert.ok(orchTaskRow(window, pa, ORCH_ROWS[PA][2]), 'backlog lists the pending row');
});

test("a filter stored under the retired 'df.orch.filter' key is ignored, and a flip persists under 'df.orch.views'", t => {
  const { window, container } = seededOrch(t, {
    before: win => win.localStorage.setItem('df.orch.filter', JSON.stringify({ 1: { active: false, pending: true, complete: true } })),
  });
  const pa = orchGroup(container, PA);
  assert.deepEqual(filterButtons(pa).map(button => button.className), ['on', '', '']);

  click(window, filterButton(pa, 'backlog'));

  assert.deepEqual(JSON.parse(window.localStorage.getItem('df.orch.views'))[1], { in_flight: true, backlog: true, terminal: false });
});

const ORCH_TASK_HEADERS = ['ID', 'Title', 'Agent', 'Loops', 'Tries', 'Age', 'Lane', 'Phase', 'State', 'Deps', 'Locks', 'Status'];

test('the task table draws twelve columns, each runtime cell through rtCell or rtAge', t => {
  const { window, container } = seededOrch(t);
  const { rtCell, rtAge } = window.DF_RUNTIME_FMT;
  const pa = orchGroup(container, PA);

  assert.deepEqual([...pa.querySelectorAll('thead th')].map(th => th.textContent), ORCH_TASK_HEADERS);
  assert.ok(!container.textContent.includes('Current focus'));
  for (const row of pa.querySelectorAll('tbody tr')) assert.equal(row.querySelectorAll('td').length, ORCH_TASK_HEADERS.length);

  const runtimeCells = row => {
    const cells = [...orchTaskRow(window, pa, row).querySelectorAll('td')];
    return ['Loops', 'Tries', 'Age', 'Lane', 'Phase', 'State'].map(header => cells[ORCH_TASK_HEADERS.indexOf(header)].textContent);
  };
  const expectedCells = row => [rtCell(row.loops), rtCell(row.attempts), rtAge(row.started), rtCell(row.lane), rtCell(row.phase), rtCell(row.lane_state)].map(String);
  const [measured, bare] = ORCH_ROWS[PA];
  assert.deepEqual(runtimeCells(measured), expectedCells(measured));
  assert.deepEqual(runtimeCells(bare), expectedCells(bare));
  assert.equal(runtimeCells(measured)[0], '0', 'an honest 0 reads 0');
  assert.deepEqual(runtimeCells(bare), ['—', '—', '—', '—', '—', '—']);
  assert.ok(!pa.textContent.includes('nullm'));
});

test("an orchestrator whose selected views list nothing reads DF_ORCH_FILTER's empty label, and again with nothing selected", t => {
  const { window, container } = seededOrch(t);
  const { orchEmptyLabel } = window.DF_ORCH_FILTER;
  const pb = orchGroup(container, PB);
  assert.notEqual(orchEmptyLabel(DEFAULT_ORCH_FILTER), 'No tasks', "precondition: the label differs from tabs.jsx's fallback");

  assert.deepEqual(emptyCells(pb).map(td => td.textContent), [orchEmptyLabel(DEFAULT_ORCH_FILTER)]);

  click(window, filterButton(pb, 'in-flight'));

  assert.deepEqual(emptyCells(pb).map(td => td.textContent), [orchEmptyLabel({ in_flight: false, backlog: false, terminal: false })]);
  assert.ok(!pb.textContent.includes('[object Object]'));
});

test('offline and degraded orchestrators draw distinct pips, and offline wins when both are flagged', t => {
  const orchestrators = [
    orchestratorRow({ pid: 3, project: 'pc', running: false, offline: true, degraded: false, error: 'probe refused' }),
    orchestratorRow({ pid: 4, project: 'pd', running: true, offline: false, degraded: true }),
    orchestratorRow({ pid: 5, project: 'pe', running: false, offline: true, degraded: true }),
  ];
  const { window, container } = seededOrch(t, { orchestrators, snapshot: () => ({}) });
  const P = window.DF_CHARTS.PALETTE;
  // An assertion never compares DOM elements: a failing one would inspect
  // the whole jsdom graph to describe them, which can outlast the run.
  const pipsReading = (project, text) => [...orchGroup(container, project).querySelectorAll('.proj-head .summary > .pip')]
    .filter(pip => pip.textContent === text);

  const [offline] = pipsReading('pc', 'offline');
  assert.equal(pipsReading('pc', 'offline').length, 1);
  assert.equal(offline.getAttribute('title'), 'probe refused');
  assert.equal(offline.querySelector('.pip-dot').style.background, styledColor(window, P.bad));
  assert.equal(pipsReading('pc', 'state unknown').length, 0);

  const [degraded] = pipsReading('pd', 'state unknown');
  assert.equal(pipsReading('pd', 'state unknown').length, 1);
  assert.equal(degraded.querySelector('.pip-dot').style.background, styledColor(window, P.warn));
  assert.notEqual(degraded.querySelector('.pip-dot').style.background, styledColor(window, P.bad));

  assert.equal(pipsReading('pe', 'offline').length, 1);
  assert.equal(pipsReading('pe', 'state unknown').length, 0, 'offline suppresses the degraded pip');
});

// viewRows over a project's rows with its terminal window unrequested, as
// OrchTab lists a project whose filter does not select terminal.
function listing(window, project, filter = DEFAULT_ORCH_FILTER) {
  const { viewRows, projectRows, unrequestedTerminalRows } = window.DF_TASK_SNAPSHOT;
  return viewRows(projectRows(window.DF_DATA, project), unrequestedTerminalRows(undefined), filter);
}

test('a project whose rows are a hole draws one placeholder naming the reason', t => {
  const reason = 'the /tasks rows read for pb timed out';
  const { window, container } = seededOrch(t, {
    snapshot: vocab => {
      const entries = orchSnapshot(vocab);
      return { ...entries, [PB]: { ...entries[PB], rows: wireDatum(null, { as_of: null, state: 'unknown', reason }) } };
    },
  });
  const { placeholder } = listing(window, PB);
  assert.ok(placeholder && placeholder.title.includes(reason), 'precondition: the listing has a placeholder naming the reason');

  const cells = emptyCells(orchGroup(container, PB));

  assert.deepEqual(cells.map(td => [td.textContent, td.getAttribute('title')]), [[placeholder.text, placeholder.title]]);
});

test('a stale rows Datum lists its rows and a note saying why', t => {
  const reason = 'served from the last good read, 3h old';
  const { window, container } = seededOrch(t, {
    snapshot: vocab => {
      const entries = orchSnapshot(vocab);
      return { ...entries, [PA]: { ...entries[PA], rows: wireDatum(ORCH_ROWS[PA], { state: 'stale', reason }) } };
    },
  });
  const { notes } = listing(window, PA);
  assert.equal(notes.length, 1, 'precondition: the stale listing carries one note');
  const pa = orchGroup(container, PA);

  for (const row of ORCH_ROWS[PA].filter(row => row.status === 'in-progress')) assert.ok(orchTaskRow(window, pa, row), row.id);
  assert.deepEqual(emptyCells(pa).map(td => td.textContent), Array.from(notes));
});

function deferred() {
  let resolve;
  const promise = new Promise(settle => {
    resolve = settle;
  });
  return { promise, resolve };
}

test("selecting terminal requests that project's window once, names the request while it is pending, then lists the window", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  seedOrchestrators(window);
  const loader = window.DF_DATA_LOADER;
  const { viewRows, projectRows } = window.DF_TASK_SNAPSHOT;
  const terminalUrl = project => loader.ON_DEMAND_KEYS.terminal.url(project);
  const answer = deferred();
  const asked = stubFetch(window, { [terminalUrl(PA)]: answer.promise });
  const handle = mountOrch(harness);
  const selected = { ...DEFAULT_ORCH_FILTER, terminal: true };
  const expectedListing = () => viewRows(projectRows(window.DF_DATA, PA), loader.onDemandDatum('terminal', PA, null), selected);

  click(window, filterButton(orchGroup(handle.container, PA), 'terminal'));

  assert.deepEqual(asked.filter(url => url === terminalUrl(PA)), [terminalUrl(PA)]);
  assert.ok(!asked.includes(terminalUrl(PB)), 'pb selects no terminal view, so its window is not requested');
  const pending = expectedListing().placeholder;
  assert.ok(pending && !pending.title.includes('not yet fetched'), `precondition: the pending listing names its request: ${pending?.title}`);
  assert.deepEqual(emptyCells(orchGroup(handle.container, PA)).map(td => [td.textContent, td.getAttribute('title')]),
    [[pending.text, pending.title]]);

  const doneRow = taskRow({ id: '14', project: PA, status: 'done' });
  answer.resolve({
    ok: true,
    status: 200,
    json: async () => ({
      served_at: '2026-10-14T10:00:00+00:00',
      [loader.ON_DEMAND_KEYS.terminal.key(PA)]: wireDatum([doneRow], { state: 'lower_bound', reason: 'newest 200' }),
    }),
  });
  await settle(window);

  const landed = expectedListing();
  assert.equal(landed.placeholder, null, 'precondition: the window has landed');
  assert.equal(landed.notes.length, 1, 'precondition: the lower_bound window carries a note');
  const pa = orchGroup(handle.container, PA);
  assert.ok(orchTaskRow(window, pa, doneRow), 'the done row is listed');
  assert.deepEqual(emptyCells(pa).map(td => td.textContent), Array.from(landed.notes));

  handle.rerender({ projectFilter: [], search: '' });
  await settle(window);

  assert.deepEqual(asked.filter(url => url === terminalUrl(PA)), [terminalUrl(PA)], 'a re-render does not re-request');
});

test('tabs.jsx refuses to load without window.DF_TASK_SNAPSHOT', () => {
  assertRefusesToLoad('tabs.jsx', 'DF_TASK_SNAPSHOT');
});

// ── App chrome: the topbar pills and the rail counts ──────────────────────
// Page tests run app.jsx through mountPage() and assert the window's reports
// inside the test body: a page left open past the body later logs a React
// not-wrapped-in-act warning from App's timers, which openWindow's after-hook
// would misreport.

function openPage(t, seed = () => {}) {
  const harness = openContainingWindow(t);
  seed(harness.window);
  return { ...harness, root: harness.mountPage() };
}

function seedPage(window, patch) {
  seedDashboardData(window, { __receipt: receiptsFor(window.DF_DATA_LOADER, Object.keys(patch)), ...patch });
}

function statPill(root, label) {
  const pills = [...root.querySelectorAll('.stat-pill')].filter(pill => pill.querySelector('.lbl')?.textContent === label);
  assert.equal(pills.length, 1, `expected exactly one "${label}" stat pill`);
  return pills[0].querySelector('.val');
}

// A DatumReading's text and its tooltip (null when it has none).
function reading(element) {
  return [element.textContent, element.querySelector('span[title]')?.getAttribute('title') ?? null];
}

function viewed(window, datum, format) {
  const { text, title } = view(window, datum, format);
  return [text, title || null];
}

function railCount(root, label) {
  return railButton(root, label).querySelector('.count');
}

// 33 tasks in progress and 4 pending over one listed row, so a count taken
// from the rows reads differently from the census.
function seedOneCensus(window) {
  const vocab = window.DF_TASK_VOCAB;
  seedPage(window, {
    TASKS_SNAPSHOT: {
      [PA]: tasksSnapshotEntry([taskRow({ id: '11', project: PA })], taskCensus({ 'in-progress': 33, pending: 4 }, vocab)),
    },
  });
}

test("one fleet census feeds the topbar's tasks pill and the rail's Tasks count", t => {
  const page = openPage(t, seedOneCensus);
  const { window, root } = page;
  const { censusOver, runningOfInFlight, inFlightCount } = window.DF_TASK_SNAPSHOT;
  const census = censusOver(window.DF_DATA, null);
  const inFlight = census.value.views.in_flight;
  assert.equal(inFlight, 33, 'precondition: the census counts 33 in flight over one listed row');

  const labels = [...root.querySelectorAll('.stat-pill .lbl')].map(label => label.textContent);
  assert.ok(['live', 'paused'].includes(labels[0]), labels[0]);
  assert.deepEqual(labels.slice(1), ['orch', 'tasks', 'queue', 'spend 24h']);
  assert.deepEqual(reading(statPill(root, 'tasks')), viewed(window, census, runningOfInFlight));
  assert.ok(statPill(root, 'tasks').textContent.includes(`of ${inFlight} in-flight`));
  assert.deepEqual(reading(railCount(root, 'Tasks')), viewed(window, census, inFlightCount));
  assert.equal(railCount(root, 'Tasks').textContent, String(inFlight));
  assert.deepEqual(page.consoleErrors, []);
});

test('before /tasks delivers, the tasks pill and the rail Tasks count both read the not-yet-fetched hole', t => {
  const page = openPage(t);
  const { root } = page;

  assert.deepEqual(reading(statPill(root, 'tasks')), ['—', 'not yet fetched']);
  assert.deepEqual(reading(railCount(root, 'Tasks')), ['—', 'not yet fetched']);
  assert.deepEqual(page.consoleErrors, []);
});

test("the rail's Escalations count reads the served pending count, 0 on a cold page", t => {
  const cold = openPage(t);
  assert.equal(railCount(cold.root, 'Escalations').textContent, '0');
  assert.deepEqual(cold.consoleErrors, []);

  const rows = ['1', '2'].map(id => escalationRow({ id: `esc-${id}-1`, taskId: id, summary: `s${id}`, project: PA }));
  const page = openPage(t, window => seedPage(window, { ESCALATIONS: escalationsPayload([{ project: PA, rows }]) }));
  const pending = page.window.DF_DATA.ESCALATIONS.summary.by_status.pending;
  assert.equal(pending, 2, 'precondition: two pending escalations');

  assert.equal(railCount(page.root, 'Escalations').textContent, String(pending));
  assert.deepEqual(page.consoleErrors, []);
});

for (const { arm, queue } of [
  { arm: 'an unmeasured queue', queue: wireDatum(null, { as_of: null, state: 'unknown', reason: 'get_queue_stats: connection refused' }) },
  { arm: 'a measured queue', queue: wireDatum(writeQueueValue({ pending: 2, retry: 1 })) },
]) {
  test(`the topbar's queue pill reads the write queue Datum's pending count (${arm})`, t => {
    const page = openPage(t, window => seedPage(window, { MEMORY_STATUS: memoryStatus({ queue }) }));
    const { window, root } = page;
    const expected = viewed(window, window.DF_MEMORY_READINGS.writeQueue(window.DF_DATA), q => String(q.pending));
    assert.deepEqual(expected, queue.state === 'unknown' ? ['—', queue.reason] : ['2', null], 'precondition: the reading this arm stands for');

    assert.deepEqual(reading(statPill(root, 'queue')), expected);
    assert.deepEqual(page.consoleErrors, []);
  });
}

for (const { arm, seed, expected } of [
  { arm: 'before /costs delivers', seed: () => {}, expected: ['—', 'not yet fetched'] },
  { arm: 'with the /costs receipt', seed: window => seedPage(window, { COSTS: costsPayload({ today: 12.5 }) }), expected: ['$12.50', null] },
]) {
  test(`the topbar's spend pill reads today's spend through spendText (${arm})`, t => {
    const page = openPage(t, seed);
    const { window, root } = page;
    const { todaySpend, spendText } = window.DF_SPEND_READINGS;
    assert.deepEqual(viewed(window, todaySpend(window.DF_DATA), spendText), expected, 'precondition: the reading this arm stands for');

    assert.deepEqual(reading(statPill(root, 'spend 24h')), expected);
    assert.deepEqual(page.consoleErrors, []);
  });
}

for (const global of ['DF_TASK_SNAPSHOT', 'DF_SPEND_READINGS']) {
  test(`app.jsx refuses to load without window.${global}`, t => {
    const harness = openContainingWindow(t);
    delete harness.window[global];

    assert.throws(
      () => harness.mountPage(),
      err => err instanceof harness.window.TypeError && err.stack.includes('app.jsx'),
      `a page bootstrapped without window.${global} must fail loudly, in app.jsx, rather than load on a fallback`,
    );
  });
}

test('the loaded page defines none of the retired interim modules\' globals', t => {
  const page = openPage(t, seedOneCensus);

  for (const global of ['DF_ORCH_SUMMARY', 'DF_TASK_DONE_COUNT']) assert.ok(!(global in page.window), global);
  assert.deepEqual(page.consoleErrors, []);
});
