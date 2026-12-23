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
  openWindow,
  panelTitled,
  settle,
  statTile,
  stubFetch,
  styledColor,
} from './_render_helpers.mjs';
import { REDUX_DIR } from './_served_bundle.mjs';
import { buildDashboardWindow, seedDashboardData } from './dom_harness.mjs';
import {
  burndownBlock,
  costsPayload,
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
  assert.equal(tile.querySelector('.unit'), null);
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
