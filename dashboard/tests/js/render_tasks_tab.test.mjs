// The Tasks tab (tab_tasks.jsx), plus app.jsx's per-tab notices drawn over
// it, rendered in a jsdom window (dom_harness.mjs). Every expected value is
// taken from the shipped helpers' public globals (DF_RUNTIME_FMT,
// DF_TASK_SNAPSHOT, DF_GRAPH_LAYOUT, DF_ENDPOINT_STALENESS, DF_POLL_SCOPE,
// DF_DATA_LOADER, DF_TASK_ROW_CELLS, DF_SCHED_UTILS) over the seeded DF_DATA,
// never from script text.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';

import { REDUX_DIR } from './_served_bundle.mjs';
import {
  allowAsyncAct,
  assertRefusesToLoad,
  censusPips,
  click,
  graphNode,
  group,
  makeStale,
  moduleLocksSection,
  oneByTestId,
  openContainingWindow,
  openTab,
  openWindow,
  settle,
  stubFetch,
  styledColor,
  taskDetailOf,
  view,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  orchestratorRow,
  projectRow,
  receiptsFor,
  schedulerLockRow,
  schedulerModule,
  schedulerSnapshot,
  taskCensus,
  taskProseBody,
  taskRow,
  tasksSnapshotEntry,
  terminalWindowBody,
  wireDatum,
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

// A TASKS_SNAPSHOT entry over `rows`: a list of task rows, or a rows Datum
// already built (a hole, a partial listing).
function snapshotEntry(rows, census) {
  if (Array.isArray(rows)) return tasksSnapshotEntry(rows, census);
  return { ...tasksSnapshotEntry([], census), rows };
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
      const counts = censusCounts[project] ?? countByStatus(Array.isArray(rows) ? rows : rows.value ?? []);
      return [project, snapshotEntry(rows, taskCensus(counts, vocab))];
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

// ── Status counts: the per-project census header and the view filter (task 3516, PRD decision 3) ──

// The tab's views before anyone flips one.
const DEFAULT_VIEWS = { in_flight: true, backlog: true, terminal: false };

// Answers each project's terminal window (data.js's on-demand terminal row)
// with `answers[project]`: a list of rows, or a fetch Response. Every other
// fetch stays pending. Returns every url asked for, in order.
function answerTerminal(window, answers) {
  allowAsyncAct(window);
  const { terminal } = window.DF_DATA_LOADER.ON_DEMAND_KEYS;
  return stubFetch(window, Object.fromEntries(Object.entries(answers).map(([project, answer]) => [
    terminal.url(project),
    Array.isArray(answer)
      ? { ok: true, status: 200, json: async () => terminalWindowBody(terminal.key(project), answer) }
      : answer,
  ])));
}

// The terminal Datum the tab reads for a project it has not requested.
function unrequestedTerminal(window, project) {
  const { DF_DATA, DF_DATA_LOADER, DF_TASK_SNAPSHOT } = window;
  return DF_TASK_SNAPSHOT.unrequestedTerminalRows(DF_DATA[DF_DATA_LOADER.ON_DEMAND_KEYS.terminal.key(project)]);
}

// The filter bar's view buttons: the one .seg outside every panel (each
// project's list/by-PRD switch sits inside its group's panel).
function viewButtons(container) {
  const segs = [...container.querySelectorAll('.seg')].filter(seg => !seg.closest('.panel'));
  assert.equal(segs.length, 1, 'expected exactly one filter-bar .seg');
  return [...segs[0].querySelectorAll('button')];
}

function viewButton(window, container, key) {
  const index = window.DF_TASK_SNAPSHOT.CENSUS_VIEWS.findIndex(v => v.key === key);
  assert.ok(index >= 0, `no census view ${key}`);
  return viewButtons(container)[index];
}

const headText = groupPanel => groupPanel.querySelector('.proj-head').textContent;
const nodeCount = groupPanel => groupPanel.querySelectorAll('.node').length;
const emptyTexts = groupPanel => [...groupPanel.querySelectorAll('.empty')].map(empty => empty.textContent);

// TaskGraph's own empty state, read off a render whose filter matches
// nothing (backlog off over a pending-only project), so no test restates it.
function filterEmptySentence(t) {
  const harness = openWindow(t);
  seedTasks(harness.window, { [P]: [taskRow({ project: P, status: 'pending' })] });
  const { container } = mountTasks(harness);
  click(harness.window, viewButton(harness.window, container, 'backlog'));
  const texts = emptyTexts(group(container, P));
  assert.equal(texts.length, 1, 'the filter-empty group draws one .empty');
  return texts[0];
}

test("tab_tasks.jsx::TasksTab draws each project's census pips as the census reads, not as its rows count", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const rows = {
    [P]: [taskRow({ id: '1', project: P, status: 'in-progress' })],
    [Q]: [taskRow({ id: '2', project: Q, status: 'in-progress' })],
  };
  seedTasks(window, rows, {
    censusCounts: { [P]: { 'in-progress': 5, pending: 2 }, [Q]: { 'in-progress': 3, blocked: 1, done: 4 } },
  });
  const { container } = mountTasks(harness);
  const { projectCensus, CENSUS_VIEWS } = window.DF_TASK_SNAPSHOT;
  const palette = window.DF_CHARTS.PALETTE;

  const readings = [P, Q].map(project => {
    const census = projectCensus(window.DF_DATA, project);
    const pips = censusPips(window, group(container, project));
    assert.equal(pips.length, CENSUS_VIEWS.length);
    CENSUS_VIEWS.forEach((v, i) => {
      const expected = view(window, census, v.reading).text;
      assert.ok(pips[i].textContent.startsWith(expected), `${project} ${v.key}: "${pips[i].textContent}"`);
      assert.equal(pips[i].querySelector('.pip-dot').style.background, styledColor(window, palette[v.tone]), `${project} ${v.key}`);
    });
    const inFlight = CENSUS_VIEWS.find(v => v.key === 'in_flight');
    const fromRows = { ...census, value: taskCensus(countByStatus(rows[project]), window.DF_TASK_VOCAB) };
    assert.notEqual(view(window, fromRows, inFlight.reading).text, view(window, census, inFlight.reading).text,
      `${project}: the census must read differently from a count of its rows`);
    return pips.map(pip => pip.textContent);
  });
  assert.notDeepEqual(readings[0], readings[1], "each project's pips read its own census");
});

test('tab_tasks.jsx::TasksTab filters its rows by the census views, and lists a requested terminal window', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  const running = taskRow({ id: '1', project: P, title: 'running', status: 'in-progress' });
  const queued = taskRow({ id: '2', project: P, title: 'queued', status: 'pending' });
  const elsewhere = taskRow({ id: '3', project: Q, title: 'elsewhere', status: 'in-progress' });
  const finished = taskRow({ id: '4', project: P, title: 'finished', status: 'done' });
  seedTasks(window, { [P]: [running, queued], [Q]: [elsewhere] });
  answerTerminal(window, { [P]: [finished], [Q]: [] });
  const { container } = mountTasks(harness);

  assert.deepEqual(viewButtons(container).map(b => b.textContent), [...window.DF_TASK_SNAPSHOT.CENSUS_VIEWS.map(v => v.label)]);

  click(window, viewButton(window, container, 'backlog'));
  assert.equal(graphNode(group(container, P), queued), undefined, 'backlog off hides the pending row');
  assert.ok(graphNode(group(container, P), running), 'the in-flight row stays');
  click(window, viewButton(window, container, 'backlog'));
  assert.ok(graphNode(group(container, P), queued), 'backlog on shows the pending row again');

  assert.equal(graphNode(container, finished), undefined, 'the terminal row is not listed before its window is asked for');
  click(window, viewButton(window, container, 'terminal'));
  await settle(window);
  assert.ok(graphNode(group(container, P), finished), "the answered window's done row is listed");
  assert.equal(graphNode(group(container, Q), finished), undefined, "p's row is not listed in q's group");
  assert.equal(graphNode(group(container, P), elsewhere), undefined, "q's row is not listed in p's group");
});

test('tab_tasks.jsx::TasksTab heads each group with "n/m shown": n the drawn nodes, m every row it holds', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const rows = [
    taskRow({ id: '1', project: P, title: 'alpha', status: 'in-progress' }),
    taskRow({ id: '2', project: P, title: 'beta', status: 'pending' }),
    taskRow({ id: '3', project: P, title: 'gamma', status: 'pending' }),
  ];
  seedTasks(window, { [P]: rows });
  const { viewRows, projectRows, EVERY_VIEW } = window.DF_TASK_SNAPSHOT;
  const held = viewRows(projectRows(window.DF_DATA, P), unrequestedTerminal(window, P), EVERY_VIEW).rows.length;
  assert.equal(held, rows.length);

  const handle = mountTasks(harness);
  const shown = () => {
    const panel = group(handle.container, P);
    return { n: nodeCount(panel), text: headText(panel) };
  };
  assert.equal(shown().n, held, 'every row is drawn under the default views');
  assert.ok(shown().text.includes(`${held}/${held} shown`), shown().text);

  click(window, viewButton(window, handle.container, 'backlog'));
  const backlogOff = shown();
  assert.ok(backlogOff.n < held, 'precondition: backlog off draws fewer nodes than the group holds');
  assert.ok(backlogOff.text.includes(`${backlogOff.n}/${held} shown`), backlogOff.text);
  click(window, viewButton(window, handle.container, 'backlog'));

  handle.rerender({ ...TAB_PROPS, search: 'alpha' });
  const searched = shown();
  assert.equal(searched.n, 1, 'precondition: the search narrows the drawn nodes');
  assert.ok(searched.text.includes(`1/${held} shown`), searched.text);
});

test("tab_tasks.jsx::TasksTab draws a hole's placeholder with its reason, and not the filter-empty sentence", t => {
  const filterEmpty = filterEmptySentence(t);
  const harness = openWindow(t);
  const { window } = harness;
  seedTasks(window, { [P]: wireDatum(null, { state: 'unknown', reason: 'probe reason' }) });
  const { container } = mountTasks(harness);
  const { viewRows, projectRows } = window.DF_TASK_SNAPSHOT;

  const { placeholder } = viewRows(projectRows(window.DF_DATA, P), unrequestedTerminal(window, P), DEFAULT_VIEWS);
  assert.ok(placeholder, 'precondition: a hole lists a placeholder');
  const panel = group(container, P);
  const drawn = [...panel.querySelectorAll('.empty')].filter(empty => empty.textContent === placeholder.text);
  assert.equal(drawn.length, 1, 'the placeholder is drawn once');
  assert.equal(drawn[0].title, placeholder.title);
  assert.ok(!emptyTexts(panel).includes(filterEmpty), 'a hole must not also say no task matches the filter');
});

test("tab_tasks.jsx::TasksTab draws a partial listing's notes beside the rows it did list", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const listed = taskRow({ id: '1', project: P, status: 'in-progress' });
  seedTasks(window, { [P]: wireDatum([listed], { state: 'lower_bound', reason: 'newest 50 rows only' }) },
    { censusCounts: { [P]: { 'in-progress': 1 } } });
  const { container } = mountTasks(harness);
  const { viewRows, projectRows } = window.DF_TASK_SNAPSHOT;

  const { notes } = viewRows(projectRows(window.DF_DATA, P), unrequestedTerminal(window, P), DEFAULT_VIEWS);
  assert.ok(notes.length > 0, 'precondition: a lower_bound listing carries a note');
  const panel = group(container, P);
  const lines = [...panel.querySelectorAll('div')].map(div => div.textContent);
  for (const note of notes) assert.ok(lines.includes(note), `the note "${note}" is drawn as a line`);
  assert.ok(graphNode(panel, listed), 'the listed row is still drawn');
});

test("tab_tasks.jsx::TaskGraph colours every status member's node pip from styles.css", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  const style = window.document.createElement('style');
  style.textContent = fs.readFileSync(path.join(REDUX_DIR, 'styles.css'), 'utf8');
  window.document.head.appendChild(style);

  const { MEMBERS, VIEWS } = window.DF_TASK_VOCAB;
  const rows = MEMBERS.map((status, i) => taskRow({ id: String(i + 1), project: P, title: `status ${status}`, status }));
  const terminal = rows.filter(row => VIEWS.terminal.includes(row.status));
  seedTasks(window, { [P]: rows.filter(row => !terminal.includes(row)) });
  answerTerminal(window, { [P]: terminal });
  window.localStorage.setItem('df.tasks.views', JSON.stringify({ in_flight: true, backlog: true, terminal: true }));
  const { container } = mountTasks(harness);
  await settle(window);

  for (const row of rows) {
    const node = graphNode(container, row);
    assert.ok(node, `the ${row.status} row is not drawn`);
    const pip = node.querySelector('.status-pip');
    assert.notEqual(window.getComputedStyle(pip).background, '', `styles.css colours no ${row.status} node pip`);
  }
  const control = graphNode(container, rows[0]);
  control.className = 'node s-zzz';
  assert.equal(window.getComputedStyle(control.querySelector('.status-pip')).background, '',
    'negative control: an unknown status computes no pip background');
});

test("tab_tasks.jsx::TasksTab ignores the retired 'df.tasksFilters' key and starts on the default views", t => {
  const harness = openWindow(t);
  const { window } = harness;
  window.localStorage.setItem('df.tasksFilters', JSON.stringify({ active: true, pending: false, done: true }));
  seedTasks(window, { [P]: [taskRow({ project: P })] });
  const { container } = mountTasks(harness);

  const { CENSUS_VIEWS } = window.DF_TASK_SNAPSHOT;
  viewButtons(container).forEach((button, i) => {
    const { key } = CENSUS_VIEWS[i];
    assert.equal(button.classList.contains('on'), DEFAULT_VIEWS[key], `the ${key} view`);
  });
});

test('tab_tasks.jsx refuses to load without window.DF_TASK_SNAPSHOT', () => {
  assertRefusesToLoad('tab_tasks.jsx', 'DF_TASK_SNAPSHOT');
});

// ── Focus header (task 4137): one narrowing site feeds the head and the body ──

// Counts every call through window.DF_GRAPH_LAYOUT[name] for each of `names`,
// in calls[name]. Pass `beforeScripts` to openWindow: it traps the
// assignment of window.DF_GRAPH_LAYOUT, so tab_tasks.jsx's load-time
// destructure binds the counting wrappers. It sees a call through the window
// global only: graph_layout.js's own internal calls go through its local
// bindings and are not counted.
function layoutRecorder(names) {
  const calls = Object.fromEntries(names.map(name => [name, 0]));
  function beforeScripts(window) {
    let layout;
    Object.defineProperty(window, 'DF_GRAPH_LAYOUT', {
      configurable: true,
      enumerable: true,
      get: () => layout,
      set(assigned) {
        const wrapped = { ...assigned };
        for (const name of names) {
          const real = assigned[name];
          assert.equal(typeof real, 'function', `DF_GRAPH_LAYOUT has no function ${name}`);
          wrapped[name] = (...args) => {
            calls[name] += 1;
            return real(...args);
          };
        }
        layout = wrapped;
      },
    });
  }
  return { calls, beforeScripts };
}

// Project p holds a chain A -> B and an unrelated C; q holds one row D.
function focusFixture() {
  const a = taskRow({ id: '1', project: P, title: 'chain head' });
  const b = taskRow({ id: '2', project: P, title: 'chain tail', deps: [{ id: '1', done: false }] });
  const c = taskRow({ id: '3', project: P, title: 'unrelated' });
  const d = taskRow({ id: '4', project: Q, title: 'other project' });
  return { a, b, c, d, rows: { [P]: [a, b, c], [Q]: [d] } };
}

// A group head's "n/m shown" label: the span whose text holds ' shown'.
function shownLabel(groupPanel) {
  const labels = [...groupPanel.querySelectorAll('.proj-head .summary span')].filter(span =>
    /^\d+\/\d+ shown/.test(span.textContent));
  assert.equal(labels.length, 1, 'expected one "n/m shown" label in the group head');
  return labels[0].textContent;
}

const shownNumerator = label => Number(label.split('/')[0]);
// Whatever follows "n/m shown": a suffix the head carries only in some states.
const shownSuffix = label => label.replace(/^\d+\/\d+ shown/, '');

function enterFocusOn(window, container, task) {
  click(window, graphNode(container, task));
  const buttons = container.querySelectorAll('.focus-btn');
  assert.equal(buttons.length, 1, 'the detail pane offers one focus button for a selected task');
  click(window, buttons[0]);
}

function pressEscape(window) {
  window.React.act(() => {
    window.document.dispatchEvent(new window.KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
  });
}

// The rows a group lists under the default views: the array focusGroupView reads.
function listedRows(window, project) {
  const { viewRows, projectRows } = window.DF_TASK_SNAPSHOT;
  return viewRows(projectRows(window.DF_DATA, project), unrequestedTerminal(window, project), DEFAULT_VIEWS).rows;
}

test("tab_tasks.jsx::TasksTab heads each focused group with focusGroupView's count, the nodes its body draws", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { b, rows } = focusFixture();
  seedTasks(window, rows);
  const { container } = mountTasks(harness);
  enterFocusOn(window, container, b);

  const focus = { focusMode: true, selectedId: b.id, focusAnchorId: b.id };
  for (const project of [P, Q]) {
    const expected = window.DF_GRAPH_LAYOUT.focusGroupView(listedRows(window, project), focus);
    const panel = group(container, project);
    assert.equal(shownNumerator(shownLabel(panel)), expected.shownCount, `${project}: the head counts the narrowed rows`);
    assert.equal(nodeCount(panel), expected.shownCount, `${project}: the body draws the rows the head counts`);
  }
  assert.ok(shownNumerator(shownLabel(group(container, P))) < rows[P].length,
    'precondition: focus narrows p (its unrelated row drops out)');
});

test('tab_tasks.jsx::TasksTab says why a group focus emptied, distinct from an empty filter', t => {
  const filterEmpty = filterEmptySentence(t);
  const harness = openWindow(t);
  const { window } = harness;
  const { b, rows } = focusFixture();
  seedTasks(window, rows);
  const { container } = mountTasks(harness);
  const before = shownLabel(group(container, Q));
  enterFocusOn(window, container, b);

  const q = group(container, Q);
  const focus = { focusMode: true, selectedId: b.id, focusAnchorId: b.id };
  assert.ok(window.DF_GRAPH_LAYOUT.focusGroupView(listedRows(window, Q), focus).emptiedByFocus, 'precondition: focus empties q');
  assert.equal(shownSuffix(before), '', 'an unfocused head carries no suffix');
  assert.notEqual(shownSuffix(shownLabel(q)), '', 'an emptied head says why');
  assert.equal(shownSuffix(shownLabel(group(container, P))), '', 'a group focus did not empty carries no suffix');
  assert.equal(nodeCount(q), 0);
  const empties = emptyTexts(q);
  assert.equal(empties.length, 1, 'the emptied group draws one .empty');
  assert.notEqual(empties[0], filterEmpty, 'an emptied focus must not read as an empty filter');
});

test('tab_tasks.jsx::TasksTab still explains a group focus emptied while it is collapsed', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { b, rows } = focusFixture();
  seedTasks(window, rows);
  const { container } = mountTasks(harness);
  click(window, group(container, Q).querySelector('.proj-head'));
  assert.ok(emptyTexts(group(container, Q)).length === 0 && nodeCount(group(container, Q)) === 0,
    'precondition: the folded group renders no body');
  enterFocusOn(window, container, b);

  const q = group(container, Q);
  assert.notEqual(shownSuffix(shownLabel(q)), '', 'the folded head still says why focus emptied it');
  assert.equal(nodeCount(q), 0);
  assert.deepEqual(emptyTexts(q), [], 'the folded group still renders no body');
});

test("tab_tasks.jsx::TasksTab narrows no group through window.DF_GRAPH_LAYOUT.focusSubset", t => {
  const recorder = layoutRecorder(['focusSubset', 'focusGroupView']);
  const harness = openWindow(t, { beforeScripts: recorder.beforeScripts });
  const { window } = harness;
  const { b, rows } = focusFixture();
  seedTasks(window, rows);
  const { container } = mountTasks(harness);
  enterFocusOn(window, container, b);

  assert.ok(recorder.calls.focusGroupView > 0, 'precondition: the tab narrows through focusGroupView');
  assert.equal(recorder.calls.focusSubset, 0,
    'a second narrowing site called focusSubset through the window (an internal call would not be seen)');
});

test('tab_tasks.jsx::TasksTab drops focus on Escape: every head returns to its unfocused count', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { b, rows } = focusFixture();
  seedTasks(window, rows);
  const { container } = mountTasks(harness);
  const unfocused = Object.fromEntries([P, Q].map(project => [project, shownLabel(group(container, project))]));
  enterFocusOn(window, container, b);
  assert.notEqual(shownLabel(group(container, P)), unfocused[P], 'precondition: focus changed p\'s head');

  pressEscape(window);
  for (const project of [P, Q]) {
    assert.equal(shownLabel(group(container, project)), unfocused[project], `${project}'s head after Escape`);
  }
});

// ── Layout memo (task 5116): the graph lays out on content, not on a fresh array ──

const LAYOUT_FUNCTIONS = ['taskGraphLayout', 'computeNeighborhood', 'computeTiers', 'partitionComponents', 'orderRows'];

// A flat project p holding A and B, B depending on A. Each call builds fresh
// row objects, as every poll does.
function memoRows({ titleA = 'first', statusB = 'pending', depDone = false } = {}) {
  return [
    taskRow({ id: '1', project: P, title: titleA, status: 'in-progress' }),
    taskRow({ id: '2', project: P, title: 'second', status: statusB, deps: [{ id: '1', done: depDone }] }),
  ];
}

// The Tasks tab over memoRows(), with every call through the layout functions
// counted, and every ResizeObserver TaskGraphEdges' layout effect constructs
// (one per run) counted in `observers.built`.
function mountMemoGraph(t) {
  const recorder = layoutRecorder(LAYOUT_FUNCTIONS);
  const harness = openWindow(t, { beforeScripts: recorder.beforeScripts });
  const { window } = harness;
  const observers = { built: 0 };
  const Base = window.ResizeObserver;
  window.ResizeObserver = class extends Base {
    constructor(callback) {
      super(callback);
      observers.built += 1;
    }
  };
  seedTasks(window, { [P]: memoRows() });
  const handle = mountTasks(harness);
  const reseed = options => {
    seedTasks(window, { [P]: memoRows(options) });
    handle.rerender(TAB_PROPS);
  };
  return { window, handle, calls: recorder.calls, observers, reseed };
}

// What each counter has added since `before` (a snapshot of the counts).
function since(before, now) {
  return Object.fromEntries(Object.keys(before).map(key => [key, now[key] - before[key]]));
}

function snapshot(memo) {
  return { ...memo.calls, built: memo.observers.built };
}

test('tab_tasks.jsx::TaskGraph recomputes nothing for fresh rows of the same content', t => {
  const memo = mountMemoGraph(t);
  assert.equal(memo.calls.taskGraphLayout, 1, 'precondition: the mount laid the graph out once');
  const before = snapshot(memo);
  memo.reseed();
  const added = since(before, snapshot(memo));
  assert.equal(added.taskGraphLayout, 0, 'layout reran for identical content');
  assert.equal(added.computeNeighborhood, 0, 'the neighbourhood reran for identical content');
  assert.equal(added.built, 0, 'the edge effect reran for identical content');
});

test('tab_tasks.jsx::TaskGraph keeps its layout on a title change and draws the current title', t => {
  const memo = mountMemoGraph(t);
  const before = snapshot(memo);
  memo.reseed({ titleA: 'renamed' });
  const added = since(before, snapshot(memo));
  assert.equal(added.taskGraphLayout, 0, 'a title is not layout input');
  assert.equal(added.built, 0, 'a title change does not rerun the edge effect');
  const titles = [...memo.handle.container.querySelectorAll('.node .ttl')].map(ttl => ttl.textContent);
  assert.ok(titles.includes('renamed'), `the node draws the current row object, not layout output: ${titles}`);
});

test('tab_tasks.jsx::TaskGraph lays out again when a status changes', t => {
  const memo = mountMemoGraph(t);
  const before = snapshot(memo);
  memo.reseed({ statusB: 'blocked' });
  assert.equal(since(before, snapshot(memo)).taskGraphLayout, 1);
});

test('tab_tasks.jsx::TaskGraph recomputes only the neighbourhood and the edges on a selection', t => {
  const memo = mountMemoGraph(t);
  const before = snapshot(memo);
  click(memo.window, graphNode(memo.handle.container, memoRows()[1]));
  const added = since(before, snapshot(memo));
  assert.equal(added.computeNeighborhood, 1);
  assert.equal(added.taskGraphLayout, 0);
  assert.equal(added.built, 1, 'a selection restrokes the edges');
});

test("tab_tasks.jsx::TaskGraph redraws its edges when a dependency's done bit flips", t => {
  const memo = mountMemoGraph(t);
  const before = snapshot(memo);
  memo.reseed({ depDone: true });
  const added = since(before, snapshot(memo));
  assert.equal(added.built, 1, "a dep's done bit picks the edge stroke");
  assert.equal(added.taskGraphLayout, 0, 'a done bit is not layout input');
});

test('tab_tasks.jsx calls the layout helpers only inside taskGraphLayout, never through the window', t => {
  const memo = mountMemoGraph(t);
  memo.reseed();
  memo.reseed({ titleA: 'renamed' });
  memo.reseed({ statusB: 'blocked' });
  click(memo.window, graphNode(memo.handle.container, memoRows()[1]));
  assert.ok(memo.calls.taskGraphLayout >= 2, 'precondition: the graph was laid out more than once');
  for (const name of ['computeTiers', 'partitionComponents', 'orderRows']) {
    assert.equal(memo.calls[name], 0, `${name} was called through window.DF_GRAPH_LAYOUT`);
  }
});

test('tab_tasks.jsx refuses to load without window.DF_GRAPH_LAYOUT', () => {
  assertRefusesToLoad('tab_tasks.jsx', 'DF_GRAPH_LAYOUT');
});

// ── Terminal window (PRD decision 5, task 4416): requested once, as a project enters the wanted set ──

const EVERY_VIEW_ON = { in_flight: true, backlog: true, terminal: true };

function deferred() {
  let resolve;
  const promise = new Promise(settleWith => {
    resolve = settleWith;
  });
  return { promise, resolve };
}

function terminalUrl(window, project) {
  return window.DF_DATA_LOADER.ON_DEMAND_KEYS.terminal.url(project);
}

// How many times `asked` holds project's terminal url.
function terminalAsks(window, asked, project) {
  return asked.filter(url => url === terminalUrl(window, project)).length;
}

// p and q each holding one in-flight row, both listed flat.
function twoProjects(window) {
  seedTasks(window, {
    [P]: [taskRow({ id: '1', project: P, title: 'p row' })],
    [Q]: [taskRow({ id: '2', project: Q, title: 'q row' })],
  });
}

test('tab_tasks.jsx::TasksTab requests each visible terminal window once, as it enters the wanted set', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  twoProjects(window);
  const asked = answerTerminal(window, {});
  const handle = mountTasks(harness);
  assert.equal(terminalAsks(window, asked, P) + terminalAsks(window, asked, Q), 0, 'nothing is requested with terminal off');

  click(window, viewButton(window, handle.container, 'terminal'));
  await settle(window);
  assert.equal(terminalAsks(window, asked, P), 1);
  assert.equal(terminalAsks(window, asked, Q), 1);

  handle.rerender(TAB_PROPS);
  twoProjects(window);
  handle.rerender(TAB_PROPS);
  click(window, viewButton(window, handle.container, 'backlog'));
  click(window, viewButton(window, handle.container, 'backlog'));
  await settle(window);
  assert.equal(terminalAsks(window, asked, P), 1, 're-renders, a poll and a backlog flip ask for nothing more');
  assert.equal(terminalAsks(window, asked, Q), 1, 're-renders, a poll and a backlog flip ask for nothing more');
});

test("tab_tasks.jsx::TasksTab requests only the visible projects' terminal windows", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  twoProjects(window);
  const asked = answerTerminal(window, {});
  const { container } = mountTasks(harness, { projectFilter: [P] });
  click(window, viewButton(window, container, 'terminal'));
  await settle(window);

  assert.equal(terminalAsks(window, asked, P), 1);
  assert.equal(terminalAsks(window, asked, Q), 0, 'a filtered-out project is not requested');
});

test('tab_tasks.jsx::TasksTab requests only the entrants when the visible set grows, and keeps settled windows', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  twoProjects(window);
  const finished = taskRow({ id: '9', project: P, title: 'p finished', status: 'done' });
  const asked = answerTerminal(window, { [P]: [finished], [Q]: [] });
  const handle = mountTasks(harness, { projectFilter: [P] });
  click(window, viewButton(window, handle.container, 'terminal'));
  await settle(window);
  assert.ok(graphNode(group(handle.container, P), finished), "precondition: p's answered window is listed");

  handle.rerender({ ...TAB_PROPS, projectFilter: [] });
  await settle(window);
  assert.equal(terminalAsks(window, asked, Q), 1, 'the entrant q is requested');
  assert.equal(terminalAsks(window, asked, P), 1, 'p, already wanted, is not requested again');
  assert.ok(graphNode(group(handle.container, P), finished), "p's settled window survives q's entry");
});

test("tab_tasks.jsx::TasksTab shows a requesting project's own outcome: pending, failed, then the rows", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  const loader = window.DF_DATA_LOADER;
  const { viewRows, projectRows } = window.DF_TASK_SNAPSHOT;
  seedTasks(window, { [P]: [taskRow({ id: '1', project: P, title: 'p row' })] });
  const listing = outcome => viewRows(projectRows(window.DF_DATA, P), loader.onDemandDatum('terminal', P, outcome), EVERY_VIEW_ON);
  const titledEmpties = (container, title) =>
    [...group(container, P).querySelectorAll('.empty')].filter(empty => empty.title === title);

  const pending = deferred();
  answerTerminal(window, { [P]: pending.promise });
  const first = mountTasks(harness);
  click(window, viewButton(window, first.container, 'terminal'));
  const waiting = listing(null).placeholder;
  assert.ok(waiting, 'precondition: a pending request lists a placeholder');
  assert.equal(titledEmpties(first.container, waiting.title).length, 1, 'the pending placeholder names the request');

  pending.resolve({ ok: false, status: 500, json: async () => ({}) });
  await settle(window);
  const failed = listing(loader.REFRESH_OUTCOMES.failed).placeholder;
  assert.ok(failed && failed.title !== waiting.title, 'precondition: a failed request reads differently from a pending one');
  assert.equal(titledEmpties(first.container, failed.title).length, 1, 'the failed placeholder names the failure');
  first.unmount();

  // A fresh window, so the on-demand ledger has no settled request for p.
  const second = openWindow(t);
  const w2 = second.window;
  const rows = [taskRow({ id: '7', project: P, title: 'done one', status: 'done' }), taskRow({ id: '8', project: P, title: 'done two', status: 'cancelled' })];
  seedTasks(w2, { [P]: [taskRow({ id: '1', project: P, title: 'p row' })] });
  answerTerminal(w2, { [P]: rows });
  const { container } = mountTasks(second);
  click(w2, viewButton(w2, container, 'terminal'));
  await settle(w2);
  for (const row of rows) assert.ok(graphNode(group(container, P), row), `${row.title} is listed`);
  assert.deepEqual(emptyTexts(group(container, P)), [], 'no placeholder remains once the window lands');
});

test('tab_tasks.jsx::TasksTab counts an answered terminal window in both "n" and "m" of its head', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  const listedRow = taskRow({ id: '1', project: P, title: 'p row' });
  const terminal = [
    taskRow({ id: '7', project: P, title: 'done one', status: 'done' }),
    taskRow({ id: '8', project: P, title: 'done two', status: 'done' }),
  ];
  seedTasks(window, { [P]: [listedRow] });
  answerTerminal(window, { [P]: terminal });
  const { container } = mountTasks(harness);
  click(window, viewButton(window, container, 'terminal'));
  await settle(window);

  const held = 1 + terminal.length;
  assert.equal(nodeCount(group(container, P)), held, 'every held row is drawn with every view on');
  assert.equal(shownLabel(group(container, P)), `${held}/${held} shown`);
});

test('tab_tasks.jsx::TaskDetail opens on a selected terminal-window row, beyond the snapshot rows', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  const finished = taskRow({ id: '9', project: P, title: 'p finished', status: 'done' });
  seedTasks(window, { [P]: [taskRow({ id: '1', project: P, title: 'p row' })] });
  answerTerminal(window, { [P]: [finished] });
  const { container } = mountTasks(harness);
  click(window, viewButton(window, container, 'terminal'));
  await settle(window);

  click(window, graphNode(container, finished));
  const sub = container.querySelector('.task-detail .sub');
  assert.ok(sub, 'the detail pane did not open');
  assert.ok(sub.textContent.includes(window.DF_SHELL.taskId(finished.id)), `the pane names the terminal row: "${sub.textContent}"`);
});

// ── Prose (task 5815): the selected task's description and details, fetched on demand ──

function proseUrl(window, task) {
  return window.DF_DATA_LOADER.ON_DEMAND_KEYS.taskProse.url(task.id);
}

// Answers each task's prose url with answers[task.id]: {description, details}
// for a 200, or a fetch Response. Every other fetch stays pending. Returns
// every url asked for.
function answerProse(window, tasks, answers) {
  allowAsyncAct(window);
  const { taskProse } = window.DF_DATA_LOADER.ON_DEMAND_KEYS;
  return stubFetch(window, Object.fromEntries(tasks.filter(task => task.id in answers).map(task => {
    const answer = answers[task.id];
    const response = 'ok' in answer
      ? answer
      : { ok: true, status: 200, json: async () => taskProseBody(taskProse.key(task.id), answer) };
    return [taskProse.url(task.id), response];
  })));
}

const proseAsks = (window, asked, task) => asked.filter(url => url === proseUrl(window, task)).length;

// The detail pane's section labels and the .desc each heads.
function proseSections(container) {
  const detail = container.querySelector('.task-detail');
  assert.ok(detail, 'the detail pane is not open');
  return [...detail.querySelectorAll('.section-lbl')]
    .filter(label => label.nextElementSibling?.classList.contains('desc'))
    .map(label => ({ label: label.textContent, desc: label.nextElementSibling }));
}

const PROSE_TASKS = [
  taskRow({ id: '1', project: P, title: 'with details' }),
  taskRow({ id: '2', project: P, title: 'without details' }),
];

test('tab_tasks.jsx::TaskDetail draws the fetched description and details through MarkdownText', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  window.marked.parse = text => `<em>${text}</em>`;
  seedTasks(window, { [P]: PROSE_TASKS });
  answerProse(window, PROSE_TASKS, {
    1: { description: 'the description', details: 'the details' },
    2: { description: 'only a description', details: '' },
  });
  const { container } = mountTasks(harness);

  click(window, graphNode(container, PROSE_TASKS[0]));
  await settle(window);
  assert.deepEqual(proseSections(container).map(({ label, desc }) => [label, desc.innerHTML]), [
    ['Description', '<em>the description</em>'],
    ['Details', '<em>the details</em>'],
  ]);

  click(window, graphNode(container, PROSE_TASKS[1]));
  await settle(window);
  assert.deepEqual(proseSections(container).map(({ label, desc }) => [label, desc.innerHTML]), [
    ['Description', '<em>only a description</em>'],
  ], 'empty details draw no Details section');
});

test('tab_tasks.jsx::TaskDetail requests the prose once per selection', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  seedTasks(window, { [P]: PROSE_TASKS });
  const asked = answerProse(window, PROSE_TASKS, {
    1: { description: 'one', details: '' },
    2: { description: 'two', details: '' },
  });
  const handle = mountTasks(harness);

  click(window, graphNode(handle.container, PROSE_TASKS[0]));
  await settle(window);
  assert.equal(proseAsks(window, asked, PROSE_TASKS[0]), 1, 'opening the pane requests its prose');

  handle.rerender(TAB_PROPS);
  seedTasks(window, { [P]: PROSE_TASKS });
  handle.rerender(TAB_PROPS);
  await settle(window);
  assert.equal(proseAsks(window, asked, PROSE_TASKS[0]), 1, 'a re-render and a poll request nothing more');

  click(window, graphNode(handle.container, PROSE_TASKS[1]));
  await settle(window);
  assert.equal(proseAsks(window, asked, PROSE_TASKS[1]), 1, 'a new selection requests its own prose once');
  assert.equal(proseAsks(window, asked, PROSE_TASKS[0]), 1);
});

test('tab_tasks.jsx::TaskDetail says the prose is loading, then that it failed, each distinct from the answer', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  const tasks = [
    taskRow({ id: '1', project: P, title: 'pending' }),
    taskRow({ id: '2', project: P, title: 'answered' }),
    taskRow({ id: '3', project: P, title: 'failing' }),
  ];
  seedTasks(window, { [P]: tasks });
  answerProse(window, tasks, {
    2: { description: 'the answer', details: '' },
    3: { ok: false, status: 500, json: async () => ({}) },
  });
  const { container } = mountTasks(harness);
  const descriptionText = () => {
    const sections = proseSections(container).filter(({ label }) => label === 'Description');
    assert.equal(sections.length, 1, 'the pane draws one Description section');
    return sections[0].desc.textContent;
  };

  click(window, graphNode(container, tasks[0]));
  await settle(window);
  const loading = descriptionText();
  click(window, graphNode(container, tasks[1]));
  await settle(window);
  const answered = descriptionText();
  click(window, graphNode(container, tasks[2]));
  await settle(window);
  const failed = descriptionText();

  assert.equal(answered, 'the answer');
  assert.notEqual(loading, answered, 'a pending request must not read as an answer');
  assert.notEqual(failed, answered, 'a failed request must not read as an answer');
  assert.notEqual(failed, loading, 'a failed request must not read as still loading');
});

test("tab_tasks.jsx::TaskDetail ignores a row's own description and shows only the fetched one", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  const task = taskRow({ id: '1', project: P, title: 'carries prose', description: 'the row carried this' });
  seedTasks(window, { [P]: [task] });
  answerProse(window, [task], { 1: { description: 'the fetched description', details: '' } });
  const { container } = mountTasks(harness);
  click(window, graphNode(container, task));
  await settle(window);

  const detail = container.querySelector('.task-detail');
  assert.ok(detail.textContent.includes('the fetched description'));
  assert.ok(!detail.textContent.includes('the row carried this'), "the row's own description reached the pane");
});

// ── Module locks: the section asks task_row_cells.js whether anything is known ──
// tab_tasks.jsx binds locksCellState and schedulerLocksDatum when it loads, so
// a swap after the build cannot reach them. These cases install their
// sentinels through a beforeScripts accessor on window.DF_TASK_ROW_CELLS.

// A beforeScripts that traps the assignment of window.DF_TASK_ROW_CELLS and
// replaces the named functions with wrap[name](real), keeping the rest.
function rowCellsTrap(wrap) {
  return window => {
    let cells;
    Object.defineProperty(window, 'DF_TASK_ROW_CELLS', {
      configurable: true,
      enumerable: true,
      get: () => cells,
      set(assigned) {
        const replaced = { ...assigned };
        for (const [name, wrapper] of Object.entries(wrap)) {
          assert.equal(typeof assigned[name], 'function', `DF_TASK_ROW_CELLS has no function ${name}`);
          replaced[name] = wrapper(assigned[name]);
        }
        cells = replaced;
      },
    });
  };
}

// A task locking two paths in project p, which the scheduler measured unless
// `offlineProjects` lists it.
function seedLockedTask(window, { offlineProjects = [] } = {}) {
  const task = taskRow({ project: P, title: 'holds locks' });
  seedTasks(window, { [P]: [task] });
  const scheduler = schedulerSnapshot({
    offlineProjects,
    rows: [schedulerLockRow({ project: P, taskId: task.id, lockSet: ['src/a', 'src/b'] })],
    modules: [schedulerModule({ project: P, path: 'src/a', holder: task.id, holderProject: P })],
  });
  seedDashboardData(window, { SCHEDULER: scheduler, __receipt: receiptsFor(window.DF_DATA_LOADER, ['SCHEDULER']) });
  return task;
}

const lockChipsIn = root =>
  [...root.querySelectorAll('.chip')].filter(chip => [...chip.classList].some(cls => cls.startsWith('lock-')));

test("tab_tasks.jsx::TaskDetail draws the Module locks placeholder locksCellState answers, not one of its own", t => {
  const probe = { placeholder: 'probe-placeholder', title: 'probe-title' };
  const harness = openWindow(t, { beforeScripts: rowCellsTrap({ locksCellState: () => () => probe }) });
  const task = seedLockedTask(harness.window);
  const detail = taskDetailOf(harness, task, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the task');

  const section = moduleLocksSection(detail);
  assert.ok(section, 'the pane draws no Module locks section');
  assert.ok(section.body?.matches('span.chip-empty'), 'the section must draw the placeholder locksCellState answered');
  assert.equal(section.body.textContent, probe.placeholder);
  assert.equal(section.body.title, probe.title);
  assert.deepEqual(lockChipsIn(detail), [], 'a measured project holding locks drew chips past locksCellState');
});

test('tab_tasks.jsx::TaskDetail hands locksCellState the datum schedulerLocksDatum builds, and builds none of its own', t => {
  const SENTINEL = Object.freeze({ sentinel: true });
  const asked = [];
  const received = [];
  let realDatum;
  const harness = openWindow(t, {
    beforeScripts: rowCellsTrap({
      schedulerLocksDatum: real => (...args) => {
        asked.push(args);
        realDatum = real(...args);
        return SENTINEL;
      },
      locksCellState: real => (datum, lockInfo) => {
        received.push(datum);
        return real(realDatum, lockInfo);
      },
    }),
  });
  const { window } = harness;
  const task = seedLockedTask(window);
  const detail = taskDetailOf(harness, task, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the task');

  assert.ok(asked.length > 0, 'the section never asked schedulerLocksDatum');
  for (const [scheduler, project, receipts] of asked) {
    assert.equal(scheduler, window.DF_DATA.SCHEDULER);
    assert.equal(project, task.project);
    assert.equal(receipts, window.DF_DATA.__receipt);
  }
  assert.ok(received.length > 0, 'the section never asked locksCellState');
  for (const datum of received) assert.equal(datum, SENTINEL, 'locksCellState was handed a datum the section built itself');
  assert.ok(lockChipsIn(detail).length > 0, 'precondition: the measured datum drew chips');
});

test("tab_tasks.jsx::TaskDetail leaves offline_projects to schedulerLocksDatum", t => {
  const harness = openWindow(t, {
    beforeScripts: rowCellsTrap({
      // The datum the helper builds for the same snapshot with nothing offline.
      schedulerLocksDatum: real => (scheduler, project, receipts) =>
        real({ ...scheduler, offline: false, offline_projects: [] }, project, receipts),
    }),
  });
  const task = seedLockedTask(harness.window, { offlineProjects: [P] });
  assert.ok(harness.window.DF_DATA.SCHEDULER.offline_projects.includes(P), 'precondition: the scheduler lists p offline');
  const detail = taskDetailOf(harness, task, TAB_PROPS);
  assert.ok(detail, 'the detail pane never opened on the task');

  const section = moduleLocksSection(detail);
  assert.ok(section, 'the pane draws no Module locks section');
  assert.ok(!section.body.matches('.chip-empty'), 'the section read offline_projects itself and drew the em-dash');
  assert.ok(lockChipsIn(section.body).length > 0, 'the section draws the chips the helper said were known');
});

// ── Staleness: app.jsx's per-tab notices over the Tasks tab (task 7907) ──
// Page cases run app.jsx through mountPage() and assert the window's reports in
// the test body. A page lands one async App update outside act() after its
// work, so exactly that React warning is tolerated, and nothing else.

const STALE_PATH = '/api/v2/dashboard/invariants';
const PAGE_ACT_WARNING = 'Warning: An update to %s inside a test was not wrapped in act(...)';

function assertPageReports(consoleErrors) {
  assert.deepEqual(consoleErrors.filter(entry => !entry.startsWith(PAGE_ACT_WARNING)), []);
}

function staleBanners(root) {
  return [...root.querySelectorAll('.body [data-testid="endpoint-stale-banner"]')];
}

function loadingBanners(root) {
  return [...root.querySelectorAll('.body [data-testid="endpoint-loading-banner"]')];
}

function dispatchRefresh(window) {
  window.React.act(() => {
    window.dispatchEvent(new window.Event('df-data-refresh'));
  });
}

function staleNoticeText(window) {
  const [notice] = window.DF_ENDPOINT_STALENESS.staleNoticesForTab({
    paths: [STALE_PATH],
    stale: window.DF_DATA.__stale,
    now: Date.now(),
  });
  assert.ok(notice, `precondition: ${STALE_PATH} is stale`);
  return notice.text;
}

// The Tasks tab's own body under the page's .body: its census view buttons.
function tasksBodyRendered(window, root) {
  const labels = [...root.querySelectorAll('.body button')].map(button => button.textContent);
  return window.DF_TASK_SNAPSHOT.CENSUS_VIEWS.every(v => labels.includes(v.label));
}

function assertTabPremises(window) {
  const { TAB_ENDPOINTS } = window.DF_POLL_SCOPE;
  assert.ok(TAB_ENDPOINTS.tasks.includes(STALE_PATH), 'precondition: the Tasks tab polls the stale path');
  assert.ok(!TAB_ENDPOINTS.overview.includes(STALE_PATH), 'precondition: the Overview tab does not');
}

test('app.jsx draws one stale banner on the Tasks tab, which polls the path, and none on a tab that does not', async t => {
  const harness = openContainingWindow(t);
  const { window } = harness;
  assertTabPremises(window);
  await makeStale(window, [STALE_PATH]);
  const page = { ...harness, root: harness.mountPage() };

  openTab(page, 'Tasks');
  const expected = staleNoticeText(window);
  assert.deepEqual(staleBanners(page.root).map(banner => banner.textContent), [expected]);
  assert.ok(tasksBodyRendered(window, page.root), 'the stale banner replaced the Tasks tab body');

  openTab(page, 'Overview');
  assert.deepEqual(staleBanners(page.root).filter(banner => banner.textContent === expected), [],
    'a tab that does not poll the path reports it stale');
  assertPageReports(page.consoleErrors);
});

test('app.jsx shows a path gone stale at the next df-data-refresh', async t => {
  const harness = openContainingWindow(t);
  const { window } = harness;
  const page = { ...harness, root: harness.mountPage() };
  openTab(page, 'Tasks');
  await makeStale(window, [STALE_PATH]);
  assert.deepEqual(staleBanners(page.root), [], 'no banner shows before the refresh signal');

  dispatchRefresh(window);
  assert.deepEqual(staleBanners(page.root).map(banner => banner.textContent), [staleNoticeText(window)]);
  assertPageReports(page.consoleErrors);
});

test("app.jsx's clock tick re-renders no tab; a df-data-refresh re-renders the open one once", t => {
  const harness = openContainingWindow(t);
  const { window } = harness;
  const intervals = [];
  const realSetInterval = window.setInterval.bind(window);
  window.setInterval = (callback, ms, ...rest) => {
    intervals.push({ callback, ms });
    return realSetInterval(callback, ms, ...rest);
  };
  const RealTasksTab = window.DF_TASKS.TasksTab;
  let renders = 0;
  window.DF_TASKS = {
    TasksTab: props => {
      renders += 1;
      return window.React.createElement(RealTasksTab, props);
    },
  };
  const page = { ...harness, root: harness.mountPage() };
  openTab(page, 'Tasks');
  assert.ok(renders > 0, 'precondition: the stand-in TasksTab rendered');

  const ticks = intervals.filter(({ ms }) => ms === 1000);
  assert.equal(ticks.length, 1, 'expected exactly one 1000 ms interval (the clock)');
  const before = renders;
  window.React.act(() => ticks[0].callback());
  assert.equal(renders - before, 0, 'the clock tick re-rendered the Tasks tab');
  dispatchRefresh(window);
  assert.equal(renders - before, 1, 'a df-data-refresh re-renders the open tab once');
  assertPageReports(page.consoleErrors);
});

test('app.jsx draws one loading notice for the Tasks tab, however many of its paths are pending, until they land', t => {
  const harness = openContainingWindow(t);
  const { window } = harness;
  const page = { ...harness, root: harness.mountPage() };
  openTab(page, 'Tasks');
  const { TAB_ENDPOINTS } = window.DF_POLL_SCOPE;
  const pending = TAB_ENDPOINTS.tasks.filter(path => !(window.DF_DATA.__receipt || {})[path]);
  assert.ok(pending.length > 1, 'precondition: several Tasks paths are pending');

  const loading = window.DF_ENDPOINT_STALENESS.loadingNoticeForTab({
    paths: TAB_ENDPOINTS.tasks,
    receipt: window.DF_DATA.__receipt || {},
    stale: window.DF_DATA.__stale || {},
  });
  assert.ok(loading, 'precondition: the Tasks tab starts undelivered');
  assert.deepEqual(loadingBanners(page.root).map(banner => banner.textContent), [loading.text]);

  const receivedAt = Date.now();
  for (const path of TAB_ENDPOINTS.tasks) {
    window.DF_DATA.__receipt[path] = { servedAt: new Date(receivedAt).toISOString(), receivedAt };
  }
  dispatchRefresh(window);
  assert.deepEqual(loadingBanners(page.root), [], 'a loading notice outlived the delivery of every Tasks path');
  assertPageReports(page.consoleErrors);
});

for (const global of ['DF_ENDPOINT_STALENESS', 'DF_POLL_SCOPE']) {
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
