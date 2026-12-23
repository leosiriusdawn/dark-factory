// The Tasks tab (tab_tasks.jsx), plus app.jsx's per-tab notices drawn over
// it, rendered in a jsdom window (dom_harness.mjs). Every expected value is
// taken from the shipped helpers' public globals (DF_RUNTIME_FMT,
// DF_TASK_SNAPSHOT, DF_GRAPH_LAYOUT, DF_ENDPOINT_STALENESS, DF_POLL_SCOPE,
// DF_DATA_LOADER, DF_TASK_ROW_CELLS, DF_SCHED_UTILS) over the seeded DF_DATA,
// never from script text.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import {
  assertRefusesToLoad,
  graphNode,
  oneByTestId,
  openWindow,
  taskDetailOf,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  orchestratorRow,
  projectRow,
  receiptsFor,
  taskCensus,
  taskRow,
  tasksSnapshotEntry,
} from './wire_fixtures.mjs';

const P = 'p';
const Q = 'q';
const TAB_PROPS = { projectFilter: [], search: '' };

// ── Local plumbing ────────────────────────────────────────────────────────

function countByStatus(rows) {
  const counts = {};
  for (const row of rows) counts[row.status] = (counts[row.status] ?? 0) + 1;
  return counts;
}

// One running orchestrator per project, each holding its rows, as the
// /orchestrators and /tasks polls would land them. censusCounts[project], when
// given, replaces that project's census, so a census can differ from its rows.
function seedTasks(window, rowsByProject, { censusCounts = {} } = {}) {
  const projects = Object.keys(rowsByProject);
  const vocab = window.DF_TASK_VOCAB;
  seedDashboardData(window, {
    ORCHESTRATORS: projects.map((project, i) => orchestratorRow({ pid: i + 1, project, running: true })),
    PROJECTS: projects.map(projectRow),
    TASKS_SNAPSHOT: Object.fromEntries(projects.map(project => {
      const rows = rowsByProject[project];
      const counts = censusCounts[project] ?? countByStatus(rows);
      return [project, tasksSnapshotEntry(rows, taskCensus(counts, vocab))];
    })),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ORCHESTRATORS', 'TASKS_SNAPSHOT']),
  });
}

// Every seeded project listed flat, as _render_helpers.mjs::listFlat lists
// one (each of its writes replaces the stored map).
function listAllFlat(window) {
  const map = Object.fromEntries(window.DF_DATA.PROJECTS.map(p => [p.id, 'flat']));
  window.localStorage.setItem('df.tasksGroupByPrd', JSON.stringify(map));
}

// The Tasks tab with every seeded project listed flat, so each draws its graph.
function mountTasks(harness, props = {}) {
  listAllFlat(harness.window);
  return harness.mount(harness.window.DF_TASKS.TasksTab, { ...TAB_PROPS, ...props });
}

// TaskDetail's .kv grid: the value element after the span.k reading `label`.
function kv(detail, label) {
  const keys = [...detail.querySelectorAll('.kv > span.k')].filter(k => k.textContent === label);
  assert.equal(keys.length, 1, `expected exactly one "${label}" key in the detail grid, found ${keys.length}`);
  return keys[0].nextElementSibling;
}

// The age slot at the end of a graph node's meta line.
const nodeAge = node => node.querySelector('.meta').lastElementChild.textContent;

// ── Runtime (task 2637, task 2699, task 3517) ─────────────────────────────

const RUNTIME_LABELS = [
  ['loops', 'loops'],
  ['attempts', 'attempts'],
  ['lane', 'lane'],
  ['phase', 'phase'],
  ['state', 'lane_state'],
];

// The row active_tasks.py serves for a measured task, and the one it serves
// when the project's runtime snapshot is offline (every runtime field null).
const RUNTIME_ROWS = {
  measured: { loops: 2, attempts: 3, lane: '_lane-7', phase: 'EXECUTE', lane_state: 'assigned', started: 14, runtime_status: 'ok' },
  offline: { loops: null, attempts: null, lane: null, phase: null, lane_state: null, started: null, runtime_status: 'unreachable' },
};

for (const [name, fields] of Object.entries(RUNTIME_ROWS)) {
  test(`tab_tasks.jsx::TaskDetail draws each runtime cell as rtCell reads the ${name} row`, t => {
    const harness = openWindow(t);
    const task = taskRow({ project: P, ...fields });
    seedTasks(harness.window, { [P]: [task] });
    const detail = taskDetailOf(harness, task, TAB_PROPS);
    assert.ok(detail, 'the detail pane never opened on the task');

    const { rtCell } = harness.window.DF_RUNTIME_FMT;
    for (const [label, field] of RUNTIME_LABELS) {
      assert.equal(kv(detail, label).textContent, String(rtCell(task[field])), `the "${label}" cell`);
    }
  });
}

// The degraded members of active_tasks.RuntimeStatus; each must be one rtProbe
// describes, so the list cannot hold a status the helper ignores.
const DEGRADED_STATUSES = ['not_configured', 'unreachable', 'deadline_exceeded', 'unknown'];

for (const status of DEGRADED_STATUSES) {
  test(`tab_tasks.jsx::TaskDetail draws rtProbe's descriptor for runtime_status ${status}`, t => {
    const harness = openWindow(t);
    const probe = harness.window.DF_RUNTIME_FMT.rtProbe(status);
    assert.ok(probe, `rtProbe describes no probe for ${status}`);
    const task = taskRow({ project: P, ...RUNTIME_ROWS.offline, runtime_status: status });
    seedTasks(harness.window, { [P]: [task] });
    const detail = taskDetailOf(harness, task, TAB_PROPS);
    assert.ok(detail, 'the detail pane never opened on the task');

    const row = oneByTestId(detail, 'task-runtime-probe');
    assert.equal(row.title, probe.hint);
    const badges = [...row.querySelectorAll('span.badge')].filter(span => span.textContent === probe.label);
    assert.equal(badges.length, 1, 'the probe row must hold one badge reading the descriptor label');
    assert.ok(badges[0].classList.contains(probe.tone), `the badge must carry the descriptor tone ${probe.tone}`);
  });
}

test('tab_tasks.jsx::TaskDetail draws no probe row for a healthy task, though its grid renders', t => {
  const harness = openWindow(t);
  assert.equal(harness.window.DF_RUNTIME_FMT.rtProbe('ok'), null);
  const task = taskRow({ project: P, ...RUNTIME_ROWS.measured });
  seedTasks(harness.window, { [P]: [task] });
  const detail = taskDetailOf(harness, task, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the task');

  assert.ok(kv(detail, 'loops'), 'the kv grid did not render, so the absent probe row proves nothing');
  assert.deepEqual([...detail.querySelectorAll('[data-testid="task-runtime-probe"]')], []);
});

test('tab_tasks.jsx::TasksTab draws the probe banner rtProbeSummary describes over every row', t => {
  const harness = openWindow(t);
  const rows = {
    [P]: [taskRow({ id: '1', project: P, ...RUNTIME_ROWS.offline, runtime_status: 'unreachable' })],
    [Q]: [taskRow({ id: '2', project: Q, ...RUNTIME_ROWS.measured })],
  };
  seedTasks(harness.window, rows);
  const { container } = mountTasks(harness);

  const summary = harness.window.DF_RUNTIME_FMT.rtProbeSummary([...rows[P], ...rows[Q]]);
  assert.ok(summary, 'the fixture holds a degraded project, so there is a summary');
  assert.equal(oneByTestId(container, 'tasks-runtime-probe-banner').textContent, summary.text);
});

test('tab_tasks.jsx::TasksTab draws no probe banner when rtProbeSummary returns null', t => {
  const harness = openWindow(t);
  const rows = [taskRow({ project: P, ...RUNTIME_ROWS.measured })];
  seedTasks(harness.window, { [P]: rows });
  const { container } = mountTasks(harness);

  assert.equal(harness.window.DF_RUNTIME_FMT.rtProbeSummary(rows), null);
  assert.ok(graphNode(container, rows[0]), 'the tab did not render the task, so the absent banner proves nothing');
  assert.deepEqual([...container.querySelectorAll('[data-testid="tasks-runtime-probe-banner"]')], []);
});

// tasks_offline_banner.js::tasksBannerNoticesFor short-circuits to one global
// notice when /tasks is offline, so a probe notice folded into its list would
// vanish here.
test('tab_tasks.jsx::TasksTab draws the probe banner beside the offline notice, not gated by it', t => {
  const harness = openWindow(t);
  const { window } = harness;
  seedTasks(window, { [P]: [taskRow({ project: P, ...RUNTIME_ROWS.offline, runtime_status: 'unreachable' })] });
  const offline = { TASKS_OFFLINE: true, TASKS_OFFLINE_PROJECTS: [P], TASKS_PROJECT_COUNT: 1 };
  seedDashboardData(window, { ...offline, __receipt: receiptsFor(window.DF_DATA_LOADER, Object.keys(offline)) });
  const { container } = mountTasks(harness);

  const notices = window.DF_TASKS_OFFLINE_BANNER.tasksBannerNoticesFor(window.DF_DATA);
  assert.deepEqual(Array.from(notices, n => n.kind), ['global'], 'the fixture must take the short-circuit');
  oneByTestId(container, 'tasks-offline-banner');
  oneByTestId(container, 'tasks-runtime-probe-banner');
});

// (i) one timed-out project beside a healthy one: warn, not self-inflicted;
// (ii) two timed-out projects: warn, self-inflicted; (iii) one unreachable: bad.
const ACCENT_FIXTURES = {
  partialTimeout: { rows: { [P]: 'deadline_exceeded', [Q]: 'ok' }, tone: 'warn', selfInflicted: false },
  allTimedOut: { rows: { [P]: 'deadline_exceeded', [Q]: 'deadline_exceeded' }, tone: 'warn', selfInflicted: true },
  unreachable: { rows: { [P]: 'unreachable' }, tone: 'bad', selfInflicted: false },
};

function bannerAccent(t, statuses) {
  const harness = openWindow(t);
  const rows = Object.entries(statuses).map(([project, runtime_status], i) =>
    taskRow({ id: String(i + 1), project, runtime_status }));
  seedTasks(harness.window, Object.fromEntries(rows.map(row => [row.project, [row]])));
  const { container } = mountTasks(harness);
  const summary = harness.window.DF_RUNTIME_FMT.rtProbeSummary(rows);
  return { summary, accent: oneByTestId(container, 'tasks-runtime-probe-banner').style.borderLeft };
}

test("tab_tasks.jsx::TasksTab accents the probe banner by rtProbeSummary's tone, not by selfInflicted", t => {
  const drawn = {};
  for (const [name, { rows, tone, selfInflicted }] of Object.entries(ACCENT_FIXTURES)) {
    const { summary, accent } = bannerAccent(t, rows);
    assert.equal(summary.tone, tone, `${name}: tone`);
    assert.equal(summary.selfInflicted, selfInflicted, `${name}: selfInflicted`);
    assert.ok(accent, `${name}: the banner draws no left rule`);
    drawn[name] = accent;
  }
  assert.equal(drawn.partialTimeout, drawn.allTimedOut, 'two warn summaries must share an accent whatever selfInflicted says');
  assert.notEqual(drawn.unreachable, drawn.allTimedOut, 'a bad summary must not wear the warn accent');
});

// selfInflicted is a claim about the dashboard's own health, so its
// denominator is every probed project: a project filter does not narrow it.
test('tab_tasks.jsx::TasksTab summarises every row in the probe banner, whatever the project filter', t => {
  const harness = openWindow(t);
  const rows = {
    [P]: [taskRow({ id: '1', project: P, runtime_status: 'ok' })],
    [Q]: [taskRow({ id: '2', project: Q, runtime_status: 'unreachable' })],
  };
  seedTasks(harness.window, rows);
  const { container } = mountTasks(harness, { projectFilter: [P] });

  const { rtProbeSummary } = harness.window.DF_RUNTIME_FMT;
  const global = rtProbeSummary([...rows[P], ...rows[Q]]);
  assert.ok(global, 'the fixture holds a degraded project');
  assert.notEqual(global.text, rtProbeSummary(rows[P])?.text, "p's rows alone must summarise differently");
  assert.equal(oneByTestId(container, 'tasks-runtime-probe-banner').textContent, global.text);
});

for (const started of [null, 14]) {
  test(`tab_tasks.jsx::TaskGraph draws an in-progress node's age as rtAge reads started ${started}`, t => {
    const harness = openWindow(t);
    const task = taskRow({ project: P, status: 'in-progress', started });
    seedTasks(harness.window, { [P]: [task] });
    const { container } = mountTasks(harness);
    const node = graphNode(container, task);
    assert.ok(node, 'the task never reached the graph');

    assert.equal(nodeAge(node), harness.window.DF_RUNTIME_FMT.rtAge(started));
    assert.ok(!node.textContent.includes('null'), `the node reads "${node.textContent}"`);
  });

  // Each .jsx top-level binding compiles to a global var (the SCOPE note in
  // classic_script_scope.test.mjs), so a later .jsx binding of the same name
  // replaces the age formatter TaskDetail calls. The case with a known age
  // catches that.
  test(`tab_tasks.jsx::TaskDetail ends its subtitle with the age rtAge reads for started ${started}`, t => {
    const harness = openWindow(t);
    const task = taskRow({ project: P, status: 'in-progress', started });
    seedTasks(harness.window, { [P]: [task] });
    const detail = taskDetailOf(harness, task, TAB_PROPS);
    assert.ok(detail, 'the detail pane never opened on the task');

    const age = harness.window.DF_RUNTIME_FMT.rtAge(started);
    const sub = detail.querySelector('.sub').textContent;
    if (started == null) {
      assert.ok(sub.endsWith(` · ${age}`), `an unknown age ends the subtitle bare: "${sub}"`);
      assert.ok(!sub.includes('running'), `an unknown age is not running: "${sub}"`);
    } else {
      assert.ok(sub.endsWith(` · ${age} running`), `the subtitle reads "${sub}"`);
    }
  });
}

test('tab_tasks.jsx refuses to load without window.DF_RUNTIME_FMT', () => {
  assertRefusesToLoad('tab_tasks.jsx', 'DF_RUNTIME_FMT');
});
