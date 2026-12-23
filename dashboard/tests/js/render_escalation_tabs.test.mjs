// The Escalations tab (tab_escalations.jsx) and the Escalation-analytics tab
// (tab_escalation_analytics.jsx, with its lifecycle flow diagram,
// esc_flow_diagram.jsx), rendered in a jsdom window (dom_harness.mjs): the
// table, its sort, filter chips and folds, the detail sidebar, the
// unreadable-file notice, the stat strip, the queue pills, the cross-tab focus
// notices, and the page wiring that reaches each tab from the rail. Every
// expected value is computed by calling the classic-script helpers
// (DF_ESCALATION_VIEWS, DF_PINS_RECOVERY, DF_DATUM, DF_SHELL) on the same
// fixture, never restated and never read from script text.
//
// This file replaced the source-text modules test_tab_escalations.py,
// test_tab_escalation_analytics.py and test_esc_flow_diagram.py. Behaviours
// rendered elsewhere are not repeated here: the sidebar's check-owner section,
// its on-demand reads and the focus opening a row from its own queue
// (jsx_render_escalations.test.mjs); the pinning tile and chip and tab_tasks.jsx's
// persisted preferences (jsx_render.test.mjs); the analytics time charts'
// regime markers (jsx_render_quality.test.mjs); the persistence policy each
// consumer goes through (render_persisted_state_consumers.test.mjs).
import { test } from 'node:test';
import assert from 'node:assert/strict';

import {
  assertRefusesToLoad,
  click,
  oneByTestId,
  openContainingWindow,
  openTab,
  openWindow,
  railButton,
  statTile,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  escalationAnalytics,
  escalationRow,
  escalationsPayload,
  openEscalationItem,
  projectRow,
  receiptsFor,
  wireDatum,
} from './wire_fixtures.mjs';

const PA = 'pa';
const PB = 'pb';
const ESCALATIONS_PATH = '/api/v2/dashboard/escalations';

// ── Shared fixtures and readers ──────────────────────────────────────────
// Assertions compare text, counts and booleans, never a DOM element: a failing
// assert.equal on a jsdom element inspects the whole window to print its diff.

function row(id, overrides = {}) {
  return escalationRow({ id: `esc-${id}`, taskId: id, summary: `summary ${id}`, project: PA, ...overrides });
}

function seedEscalations(window, payload, extra = {}) {
  seedDashboardData(window, {
    ESCALATIONS: payload,
    ...extra,
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ESCALATIONS', ...Object.keys(extra)]),
  });
}

// The Escalations tab mounted on `payload`, with `props` over an empty filter.
function mountEscalations(harness, payload, props = {}) {
  seedEscalations(harness.window, payload);
  return harness.mount(harness.window.DF_TABS.EscalationsTab, { projectFilter: [], ...props });
}

function groupHeads(container) {
  return [...container.querySelectorAll('.proj-head')];
}

function groupLabels(container) {
  return groupHeads(container).map(head => head.querySelector('.name').textContent);
}

// The group labelled `label`: its panel.
function group(container, label) {
  const head = groupHeads(container).find(candidate => candidate.querySelector('.name').textContent === label);
  assert.ok(head, `no group labelled ${label}`);
  return head.closest('.panel');
}

// Each table row's summary cell, in rendered order.
function shownSummaries(root) {
  return [...root.querySelectorAll('tbody tr')].map(tr => tr.children[4].textContent);
}

function buttonReading(container, text) {
  const found = [...container.querySelectorAll('button')].filter(button => button.textContent === text);
  assert.equal(found.length, 1, `expected exactly one "${text}" button, found ${found.length}`);
  return found[0];
}

function storedValue(window, key) {
  const raw = window.localStorage.getItem(key);
  return raw === null ? null : JSON.parse(raw);
}

// ── Registration and the seed ────────────────────────────────────────────

test("data.js polls /escalations into ESCALATIONS at every window, never through a ?window= variant", t => {
  const { window } = openWindow(t);
  const loader = window.DF_DATA_LOADER;
  for (const win of ['24h', '7d']) {
    const endpoints = loader.endpointsFor(win);
    assert.ok('ESCALATIONS' in endpoints[ESCALATIONS_PATH], `${win}: /escalations does not land ESCALATIONS`);
    const windowed = Object.entries(endpoints).filter(([url, specs]) => url.includes('?window=') && 'ESCALATIONS' in specs);
    assert.deepEqual(windowed, [], `${win}: a windowed url lands ESCALATIONS`);
  }
});

test("the tab mounted on data.js's own ESCALATIONS seed renders no group, no unreadable count and no undefined or NaN", t => {
  const harness = openWindow(t);
  const seed = harness.window.DF_DATA.ESCALATIONS;
  assert.ok(seed.summary.by_level && seed.summary.by_status, 'the seed carries both summary counts');
  assert.equal(seed.summary.skipped_count, 0);

  const { container } = harness.mount(harness.window.DF_TABS.EscalationsTab, { projectFilter: [] });
  assert.equal(groupHeads(container).length, 0, 'the seed draws a group');
  assert.ok(!container.textContent.includes('unreadable'), container.textContent);
  assert.ok(!/undefined|NaN/.test(container.textContent), container.textContent);
});

test("DF_TABS gains EscalationsTab beside tabs.jsx's components, and it draws one group per subsection, labelled", t => {
  const harness = openWindow(t);
  const { DF_TABS } = harness.window;
  assert.equal(typeof DF_TABS.EscalationsTab, 'function');
  assert.equal(typeof DF_TABS.OrchTab, 'function', "the export must add to tabs.jsx's object, not replace it");

  const { container } = mountEscalations(harness, escalationsPayload([
    { project: PA, rows: [row('1')] },
    { project: PB, rows: [row('2', { project: PB })] },
  ]));
  assert.deepEqual(groupLabels(container), [PA, PB]);
  assert.deepEqual(shownSummaries(group(container, PA)), ['summary 1']);
  assert.deepEqual(shownSummaries(group(container, PB)), ['summary 2']);
});

// ── Page wiring: the rail, the tab switch and the toolbar ────────────────
// Page tests assert the window's reports inside the body, as
// render_overview_orchestrators.test.mjs's app-chrome section does.

function openPage(t, seed) {
  const harness = openContainingWindow(t);
  seed(harness.window);
  return { ...harness, root: harness.mountPage() };
}

function seedTwoProjects(window) {
  seedEscalations(window, escalationsPayload([
    { project: PA, rows: [row('1'), row('3')] },
    { project: PB, rows: [row('2', { project: PB })] },
  ]), { PROJECTS: [projectRow(PA), projectRow(PB)] });
}

function toolbarControl(root, label) {
  return [...root.querySelectorAll('.toolbar .multi')].find(multi => multi.querySelector('.lbl')?.textContent === label);
}

test("the rail's Escalations entry carries its glyph and the served pending count, and opens the tab", t => {
  const page = openPage(t, seedTwoProjects);
  const { window, root } = page;
  const entry = railButton(root, 'Escalations');
  assert.ok(entry.querySelector('.glyph svg'), 'the Escalations entry draws no glyph');
  assert.equal(entry.querySelector('.count').textContent, String(window.DF_DATA.ESCALATIONS.summary.by_status.pending));

  openTab(page, 'Escalations');
  assert.deepEqual(groupLabels(root), [PA, PB]);
  assert.ok(shownSummaries(root).includes('summary 2'), 'a seeded row is not on the opened tab');
  assert.deepEqual(page.consoleErrors, []);
});

test('on the Escalations tab the toolbar offers no search and no agent filter, and its project choice narrows the groups', t => {
  const page = openPage(t, seedTwoProjects);
  const { window, root } = page;
  openTab(page, 'Escalations');
  assert.ok(!root.querySelector('.toolbar .search-input'), 'the Escalations toolbar draws a search input');
  assert.ok(!toolbarControl(root, 'agent'), 'the Escalations toolbar draws an agent filter');

  const projects = toolbarControl(root, 'project');
  assert.ok(projects, 'the Escalations toolbar draws no project control');
  click(window, projects);
  const choice = [...projects.parentElement.querySelectorAll('label')].find(label => label.textContent === PB);
  assert.ok(choice, `the project control offers no ${PB}`);
  click(window, choice.querySelector('input[type="checkbox"]'));

  assert.deepEqual(groupLabels(root), [PA]);
  assert.deepEqual(page.consoleErrors, []);
});

// ── The table: sort, folds and filter chips ──────────────────────────────

const SORT_ROWS = [
  row('100'),
  row('9'),
  row('10', { id: 'esc-10-late', summary: 'summary 10 late', timestamp: '2026-10-14T09:00:00+00:00' }),
  row('10', { id: 'esc-10-early', summary: 'summary 10 early', timestamp: '2026-10-14T08:00:00+00:00' }),
  row('abc'),
];

test('rows sort by numeric task id, equal ids by timestamp and a non-numeric id last, and the toggle reverses all but that', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { container } = mountEscalations(harness, escalationsPayload([{ project: PA, rows: SORT_ROWS }]));

  assert.deepEqual(shownSummaries(container), ['summary 9', 'summary 10 early', 'summary 10 late', 'summary 100', 'summary abc']);
  assert.equal(storedValue(window, 'df.esc.sort'), null, 'the default sort is stored');

  click(window, buttonReading(container, 'task ↑'));
  assert.deepEqual(shownSummaries(container), ['summary 100', 'summary 10 late', 'summary 10 early', 'summary 9', 'summary abc']);
  buttonReading(container, 'task ↓');
  assert.deepEqual(storedValue(window, 'df.esc.sort'), { key: 'task', dir: 'desc' });

  click(window, buttonReading(container, 'task ↓'));
  assert.equal(window.localStorage.getItem('df.esc.sort'), null, 'flipping back to the default leaves the key stored');
});

test("'collapse all' folds every group and relabels to 'expand all', which reopens them", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { container } = mountEscalations(harness, escalationsPayload([
    { project: PA, rows: [row('1')] },
    { project: PB, rows: [row('2', { project: PB })] },
  ]));
  const openStates = () => groupHeads(container).map(head => head.dataset.open);
  assert.deepEqual(openStates(), ['true', 'true']);

  click(window, buttonReading(container, '⌃ collapse all'));
  assert.deepEqual(openStates(), ['false', 'false']);
  assert.deepEqual(shownSummaries(container), []);

  click(window, buttonReading(container, '⌄ expand all'));
  assert.deepEqual(openStates(), ['true', 'true']);
  buttonReading(container, '⌃ collapse all');
});

test('the level and status chips filter every group at once, resolved hidden by default, and the choice is stored until restored', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const rowsOf = (project, base) => [
    row(`${base + 1}`, { project, level: 1, summary: `${project} L1 pending` }),
    row(`${base + 2}`, { project, level: 1, status: 'resolved', summary: `${project} L1 resolved` }),
    row(`${base + 3}`, { project, level: 2, summary: `${project} L2 pending` }),
  ];
  const { container } = mountEscalations(harness, escalationsPayload([
    { project: PA, rows: rowsOf(PA, 10) },
    { project: PB, rows: rowsOf(PB, 20) },
  ]));
  const chips = [...container.querySelectorAll('button.chip')].map(chip => chip.textContent);
  for (const chip of ['L0', 'L1', 'L2', 'pending', 'resolved', 'dismissed']) assert.ok(chips.includes(chip), `no ${chip} chip`);
  const shownIn = project => shownSummaries(group(container, project));

  for (const project of [PA, PB]) assert.deepEqual(shownIn(project), [`${project} L1 pending`, `${project} L2 pending`]);
  assert.equal(window.localStorage.getItem('df.esc.filter'), null, 'the default filter is stored');

  click(window, buttonReading(container, 'resolved'));
  for (const project of [PA, PB]) {
    assert.deepEqual(shownIn(project), [`${project} L1 pending`, `${project} L1 resolved`, `${project} L2 pending`]);
  }
  click(window, buttonReading(container, 'L2'));
  for (const project of [PA, PB]) assert.deepEqual(shownIn(project), [`${project} L1 pending`, `${project} L1 resolved`]);
  const stored = storedValue(window, 'df.esc.filter');
  assert.equal(stored.statuses.resolved, true);
  assert.equal(stored.levels[2], false);

  click(window, buttonReading(container, 'resolved'));
  click(window, buttonReading(container, 'L2'));
  assert.equal(window.localStorage.getItem('df.esc.filter'), null, 'restoring the default leaves the key stored');
});

// ── The detail sidebar ───────────────────────────────────────────────────
// The check-owner section, the on-demand detail and description, and a hole
// card's reason are jsx_render_escalations.test.mjs's.

test("clicking a row opens one dialog with the record's fields and its task card's title and status, and × closes it", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const detailed = row('42', {
    category: 'cleanup_needed',
    agentRole: 'implementer',
    worktree: '/w/42',
    suggestedAction: 'rebase the branch',
    resolution: 'rebased',
    workflowState: 'verify',
    severity: 'high',
  });
  const { container } = mountEscalations(harness, escalationsPayload([{ project: PA, rows: [detailed] }]));
  assert.ok(!container.querySelector('[role="dialog"]'), 'a sidebar is open before any click');

  click(window, container.querySelector('tbody tr'));
  const dialogs = container.querySelectorAll('[role="dialog"]');
  assert.equal(dialogs.length, 1);
  const dialog = dialogs[0];
  const text = dialog.textContent;
  const badges = [...dialog.querySelectorAll('.sched-drawer-head .badge')].map(badge => badge.textContent);
  assert.deepEqual(badges, ['L2', 'pending', 'high']);
  for (const shown of [
    detailed.summary, 'category: cleanup_needed', 'agent: implementer', 'worktree: /w/42',
    'Suggested Actionrebase the branch', 'Resolutionrebased', 'Workflow:verify', `Project${PA}`,
  ]) {
    assert.ok(text.includes(shown), `the sidebar does not show "${shown}": ${text}`);
  }

  const card = window.DF_ESCALATION_VIEWS.taskCard(detailed, window.DF_DATA.__receipt, Date.now());
  assert.equal(card.isHole, false, 'precondition: the fixture task card is a reading');
  const linked = dialog.querySelector('[data-testid="esc-linked-task"]');
  assert.ok(linked.textContent.includes(card.task.title), linked.textContent);
  assert.ok([...linked.querySelectorAll('.badge')].some(badge => badge.textContent === card.task.status), linked.textContent);

  click(window, dialog.querySelector('button[aria-label="Close drawer"]'));
  assert.ok(!container.querySelector('[role="dialog"]'), '× left the sidebar open');
});

// ── The unreadable-queue-file notice ─────────────────────────────────────

const UNREADABLE = 'esc-unreadable-';

function skippedFiles(count) {
  return Array.from({ length: count }, (_, i) => ({ path: `${UNREADABLE}${i}.json`, error: `Expecting value: line ${i + 1}` }));
}

function skippedNotices(container) {
  return [...container.querySelectorAll('[data-testid="escalation-skipped"]')];
}

test('a subsection with unreadable files names each path and error under a headline stating the total', t => {
  const harness = openWindow(t);
  const skipped = skippedFiles(2);
  const { container } = mountEscalations(harness, escalationsPayload([{ project: PA, rows: [row('1')], skipped }]));

  const [notice] = skippedNotices(container);
  assert.equal(skippedNotices(container).length, 1);
  assert.ok(notice.firstChild.textContent.startsWith(`${skipped.length} queue file(s) unreadable`), notice.firstChild.textContent);
  for (const { path, error } of skipped) {
    assert.ok(notice.textContent.includes(path) && notice.textContent.includes(error), notice.textContent);
  }
});

test('an overflowing notice lists some files and counts the rest, the two summing to the total', t => {
  const harness = openWindow(t);
  const skipped = skippedFiles(120);
  const { container } = mountEscalations(harness, escalationsPayload([{ project: PA, rows: [row('1')], skipped }]));

  const [notice] = skippedNotices(container);
  const lines = [...notice.children].map(line => line.textContent);
  const listed = lines.filter(line => line.startsWith(UNREADABLE)).length;
  const overflow = lines.map(line => /and (\d+) more/.exec(line)).find(Boolean);
  assert.ok(overflow, `no overflow line under ${listed} listed files: ${lines.at(-1)}`);
  assert.ok(listed > 0 && Number(overflow[1]) > 0);
  assert.equal(listed + Number(overflow[1]), skipped.length);
  assert.ok(lines[0].startsWith(`${skipped.length} queue file(s)`), 'the headline understates the total');
});

test('the notice survives every row being filtered out and every chip turned off', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const skipped = skippedFiles(2);
  const { container } = mountEscalations(harness, escalationsPayload([
    { project: PA, rows: [row('1', { status: 'resolved' })], skipped },
  ]));
  const panel = group(container, PA);
  assert.equal(skippedNotices(panel).length, 1);
  assert.ok(panel.textContent.includes('No escalations match current filters.'), panel.textContent);

  for (const chip of ['L0', 'L1', 'L2', 'pending']) click(window, buttonReading(container, chip));
  for (const chip of ['L0', 'L1', 'L2', 'pending', 'resolved', 'dismissed']) {
    assert.ok(!buttonReading(container, chip).classList.contains('on'), `${chip} is still on`);
  }
  assert.equal(skippedNotices(container).length, 1, 'turning every chip off hid the notice');
});

test("a folded group still shows its unreadable count, and the header counts the payload's unreadable files only when there are some", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const skipped = skippedFiles(3);
  const payload = escalationsPayload([{ project: PA, rows: [row('1')], skipped }, { project: PB, rows: [row('2', { project: PB })] }]);
  const handle = mountEscalations(harness, payload);
  const { container } = handle;
  const headerCount = () => container.querySelector('span[title^="Across all queues"]');

  click(window, groupHeads(container)[0]);
  const head = groupHeads(container)[0];
  assert.equal(head.dataset.open, 'false');
  assert.equal(skippedNotices(container).length, 0, 'the folded group still draws its notice');
  const pips = [...head.querySelectorAll('.summary .pip')].map(pip => pip.textContent);
  assert.ok(pips.includes(`${skipped.length} unreadable`), `the folded group's pips: ${pips.join(' | ')}`);
  assert.equal(headerCount()?.textContent, ` · ${payload.summary.skipped_count} unreadable`);

  seedEscalations(window, escalationsPayload([{ project: PA, rows: [row('1')] }]));
  handle.rerender({ projectFilter: [] });
  assert.ok(!headerCount(), 'the header counts unreadable files at 0');
  assert.ok(!container.textContent.includes('unreadable'), container.textContent);
});

// ── The stat strip ───────────────────────────────────────────────────────
// It reads ESCALATION_ANALYTICS over the trailing 7 days before the payload's
// own generated_at. The fixture carries rows inside that window and rows far
// older, so a strip that read every row, or windowed on the browser clock,
// reads differently.

const STRIP_TILES = ['benign rate', 'open in history', '6h breaches', 'esc / done', 'churn 24h', 'pinning'];
const IN_WINDOW = ['2026-10-10', '2026-10-12'];
const OLD = '2026-08-01';

function stripWorkflow() {
  return {
    flow_daily: [
      { date: IN_WINDOW[0], source: 'implementer', level: 1, tier: 'steward', class: 'benign', n: 3 },
      { date: IN_WINDOW[0], source: 'implementer', level: 1, tier: 'steward', class: 'actionable', n: 1 },
      { date: IN_WINDOW[1], source: 'reviewer', level: 1, tier: 'steward', class: 'moot-terminal-subject', n: 4 },
      { date: OLD, source: 'implementer', level: 1, tier: 'steward', class: 'benign', n: 40 },
    ],
    esc_per_done_daily: [
      { date: IN_WINDOW[0], filings: 4, done: 2, ratio: 2 },
      { date: IN_WINDOW[1], filings: 4, done: 5, ratio: 0.8 },
      { date: OLD, filings: 90, done: 1, ratio: 90 },
    ],
    churn_daily: { [IN_WINDOW[0]]: 1, [IN_WINDOW[1]]: 2, [OLD]: 50 },
    done_counts_read: true,
    tier_weekly: {},
    action_mix: {},
  };
}

// Two sources whose classified-weighted stamped share (0.5*10 + 0.2*30) / 40
// = 27.5% rounds to 28%, where an unweighted mean would read 35%.
const STRIP_SOURCES = [
  { source: 'implementer', filings: 10, classes: { benign: 6, actionable: 4 }, classified: 10, stamped_share: 0.5 },
  { source: 'reviewer', filings: 30, classes: { benign: 10, actionable: 20 }, classified: 30, stamped_share: 0.2 },
];

function stripAnalytics() {
  return escalationAnalytics([
    {
      project: PA,
      workflow: stripWorkflow(),
      origin: { sources: STRIP_SOURCES, daily_by_source: {} },
      openItems: [
        openEscalationItem({ id: 'esc-o1', taskId: '1', breach6h: true }),
        openEscalationItem({ id: 'esc-o2', taskId: '2', breach6h: true }),
        openEscalationItem({ id: 'esc-o3', taskId: '3' }),
      ],
      views: { queue_pending: wireDatum(2), open_in_history: wireDatum(5) },
    },
    {
      project: PB,
      workflow: { flow_daily: [], esc_per_done_daily: [], churn_daily: {}, done_counts_read: true, tier_weekly: {}, action_mix: {} },
      views: { queue_pending: wireDatum(1), open_in_history: wireDatum(4) },
    },
  ]);
}

function seedStrip(window, escalations = escalationsPayload([{ project: PA, rows: [row('1')] }])) {
  seedEscalations(window, escalations, { ESCALATION_ANALYTICS: stripAnalytics() });
}

function mountStrip(harness, props = {}) {
  seedStrip(harness.window);
  return harness.mount(harness.window.DF_TABS.EscalationsTab, { projectFilter: [], ...props });
}

function tileValue(container, label) {
  return statTile(container, label).querySelector('.val').textContent;
}

function tileHint(container, label) {
  return statTile(container, label).querySelector('.lbl span')?.textContent;
}

// The strip's windowed inputs for `projects`, computed by the classic-script
// readers over the fixture's in-window rows.
function windowedReadings(window, projects) {
  const views = window.DF_ESCALATION_VIEWS;
  const entries = window.DF_DATA.ESCALATION_ANALYTICS.per_project.filter(p => projects.includes(p.project));
  const inWindow = rows => (rows || []).filter(r => IN_WINDOW.includes(r.date));
  const classSplit = views.windowedClassSplit(entries.flatMap(p => inWindow((p.workflow || {}).flow_daily)));
  const escPerDone = views.windowedEscPerDone(entries.map(p => ({
    project: p.project,
    doneCountsRead: (p.workflow || {}).done_counts_read,
    rows: inWindow((p.workflow || {}).esc_per_done_daily),
  })));
  const churn = entries.reduce((sum, p) => sum + IN_WINDOW.reduce((n, d) => n + (((p.workflow || {}).churn_daily || {})[d] || 0), 0), 0);
  return { classSplit, escPerDone, churn };
}

const percent = rate => `${Math.round(rate * 100)}%`;

test('the strip draws its six tiles from ESCALATION_ANALYTICS, above the level and status controls', t => {
  const harness = openWindow(t);
  const { container } = mountStrip(harness);
  const labels = [...container.querySelectorAll('.kpi .lbl')].map(label => label.firstChild.textContent);
  assert.deepEqual(labels, STRIP_TILES);

  const levelLabel = [...container.querySelectorAll('span')].find(span => span.textContent === 'Level:');
  const order = statTile(container, 'benign rate').compareDocumentPosition(levelLabel);
  assert.ok(order & harness.window.Node.DOCUMENT_POSITION_FOLLOWING, 'the strip renders below the controls');
});

test('the strip reads the windowed class split over every class, the weighted stamped share, breaches, esc/done and churn', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { container } = mountStrip(harness);
  const { classSplit, escPerDone, churn } = windowedReadings(window, [PA, PB]);
  assert.ok(classSplit.byClass['moot-terminal-subject'] > 0, 'precondition: a third class is in the window');
  assert.notEqual(classSplit.benignShare, 3 / 4, 'precondition: a benign-vs-actionable share would read differently');

  assert.equal(tileValue(container, 'benign rate'), percent(classSplit.benignShare));
  assert.equal(tileHint(container, 'benign rate'), ' · 28% stamped');

  const openItems = window.DF_DATA.ESCALATION_ANALYTICS.per_project.flatMap(p => p.lifespan.open_items);
  assert.equal(tileValue(container, '6h breaches'), String(openItems.filter(item => item.breach_6h).length));
  assert.equal(tileHint(container, '6h breaches'), ` · of ${openItems.length} open`);

  assert.equal(tileValue(container, 'esc / done'), escPerDone.ratio.toFixed(2));
  assert.equal(tileValue(container, 'churn 24h'), percent(churn / escPerDone.filings));
});

test('the strip windows on generated_at, so a browser clock a year later leaves every tile unchanged', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const handle = mountStrip(harness);
  const readAll = () => STRIP_TILES.map(label => tileValue(handle.container, label));
  const before = readAll();
  const { escPerDone } = windowedReadings(window, [PA, PB]);
  assert.equal(before[3], escPerDone.ratio.toFixed(2), 'the esc / done tile counts rows outside the window');

  const realNow = window.Date.now();
  window.Date.now = () => realNow + 365 * 86400000;
  handle.rerender({ projectFilter: [] });
  assert.deepEqual(readAll(), before);
});

test("the benign rate, esc / done and churn tiles each draw a history sparkline", t => {
  const harness = openWindow(t);
  const { container } = mountStrip(harness);
  for (const label of ['benign rate', 'esc / done', 'churn 24h']) {
    assert.ok(statTile(container, label).querySelector('.spark svg'), `the ${label} tile draws no sparkline`);
  }
});

test("the 'open in history' tile reads openInHistoryOver for the project filter", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { DF_ESCALATION_VIEWS: views, DF_DATUM: datum } = window;
  const handle = mountStrip(harness);
  const expected = filter => datum.datumView(views.openInHistoryOver(window.DF_DATA, filter)).text;
  assert.notEqual(expected([]), expected([PA]), 'precondition: the filter changes the reading');

  assert.equal(tileValue(handle.container, 'open in history'), expected([]));
  handle.rerender({ projectFilter: [PA] });
  assert.equal(tileValue(handle.container, 'open in history'), expected([PA]));
});

// ── The queue pills and the corpus age ───────────────────────────────────

test("the header's queue-pending pill reads the queue_pending view, not the status count", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const payload = escalationsPayload([{ project: PA, rows: [row('1')] }], {
    views: { queue_pending: wireDatum(7), open_in_history: wireDatum(9) },
  });
  seedStrip(window, payload);
  const { container } = harness.mount(window.DF_TABS.EscalationsTab, { projectFilter: [] });
  const expected = window.DF_DATUM.datumView(window.DF_ESCALATION_VIEWS.queuePending(window.DF_DATA)).text;
  assert.notEqual(expected, String(payload.summary.by_status.pending), 'precondition: the view differs from the count');

  const pill = [...container.querySelectorAll('span')].find(span => span.firstChild?.nodeType === 1 && span.textContent.includes(' queue pending · '));
  assert.ok(pill, 'no queue-pending pill');
  assert.equal(pill.firstChild.textContent, expected);
});

test("a subsection's queue-pending pip reads its own queue_pending view", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const payload = escalationsPayload([
    { project: PA, rows: [row('1')], views: { queue_pending: wireDatum(6), open_in_history: wireDatum(6) } },
  ]);
  seedStrip(window, payload);
  const { container } = harness.mount(window.DF_TABS.EscalationsTab, { projectFilter: [] });
  const [sec] = window.DF_DATA.ESCALATIONS.subsections;
  const expected = window.DF_DATUM.datumView(window.DF_ESCALATION_VIEWS.subsectionQueuePending(sec, window.DF_DATA.__receipt)).text;
  assert.notEqual(expected, String(sec.summary.by_status.pending), 'precondition: the view differs from the count');

  const pips = [...groupHeads(container)[0].querySelectorAll('.summary .pip')].map(pip => pip.textContent);
  assert.ok(pips.includes(`${expected} queue pending`), pips.join(' | '));
});

test('the caption titled as the walk time states the corpus age at the browser clock', t => {
  const harness = openWindow(t);
  const { window } = harness;
  // The age runs from the receipt's receivedAt (stamped at the seed, on node's
  // own clock), so the window's clock is set 25 minutes past it.
  const instant = Date.now() + 25 * 60000;
  window.Date.now = () => instant;
  const { container } = mountStrip(harness);
  const expected = window.DF_ESCALATION_VIEWS.corpusAgeCaption(window.DF_ESCALATION_VIEWS.queuePending(window.DF_DATA), instant);
  assert.ok(expected && !expected.includes('unknown'), `precondition: the walk has a known age to state: ${expected}`);

  const caption = container.querySelector('span[title="When the escalation queues were last walked"]');
  assert.equal(caption?.textContent, expected);
});

// ── The cross-tab focus handoff ──────────────────────────────────────────
// Opening a row from the focus's own queue is jsx_render_escalations.test.mjs's.

function focusedTab(harness, focus) {
  const consumed = [];
  const props = { projectFilter: [], focus, onFocusConsumed: () => consumed.push(focus.id) };
  const handle = harness.mount(harness.window.DF_TABS.EscalationsTab, props);
  return { ...handle, consumed, rerender: () => handle.rerender(props) };
}

const dialogCount = container => container.querySelectorAll('[role="dialog"]').length;

test('a focus that lands before the payload waits, naming the id, then opens the row once it arrives and is consumed once', t => {
  const harness = openWindow(t);
  const focused = row('5');
  const tab = focusedTab(harness, { queue: PA, id: focused.id });

  assert.ok(oneByTestId(tab.container, 'esc-focus-pending').textContent.includes(focused.id));
  assert.equal(dialogCount(tab.container), 0);
  assert.deepEqual(tab.consumed, []);

  seedEscalations(harness.window, escalationsPayload([{ project: PA, rows: [focused] }]));
  tab.rerender();
  assert.equal(dialogCount(tab.container), 1);
  assert.equal(tab.container.querySelectorAll('[data-testid="esc-focus-pending"]').length, 0);
  assert.deepEqual(tab.consumed, [focused.id]);
  tab.rerender();
  assert.deepEqual(tab.consumed, [focused.id], 'a later render consumed the focus again');
});

test('a focus id absent from the loaded payload is reported as a miss, consumed once, and dismissed', t => {
  const harness = openWindow(t);
  const { window } = harness;
  seedEscalations(window, escalationsPayload([{ project: PA, rows: [row('5')] }]));
  const tab = focusedTab(harness, { queue: PA, id: 'esc-gone' });

  const miss = oneByTestId(tab.container, 'esc-focus-miss');
  assert.ok(miss.textContent.includes('esc-gone'), miss.textContent);
  assert.equal(dialogCount(tab.container), 0);
  assert.deepEqual(tab.consumed, ['esc-gone']);

  click(window, miss.querySelector('button'));
  assert.equal(tab.container.querySelectorAll('[data-testid="esc-focus-miss"]').length, 0);
});

test('a focus id on two rows of its queue opens nothing, says how many it matched, is consumed once, and dismissed', t => {
  const harness = openWindow(t);
  const { window } = harness;
  // The resolved twin is filtered out by default, so the table keys stay unique.
  const twins = [row('5'), row('5', { status: 'resolved', summary: 'the resolved twin' })];
  seedEscalations(window, escalationsPayload([{ project: PA, rows: twins }]));
  const tab = focusedTab(harness, { queue: PA, id: twins[0].id });

  const notice = oneByTestId(tab.container, 'esc-focus-ambiguous');
  assert.ok(notice.textContent.includes(twins[0].id) && notice.textContent.includes(`matches ${twins.length} rows`), notice.textContent);
  assert.equal(dialogCount(tab.container), 0);
  assert.deepEqual(tab.consumed, [twins[0].id]);

  click(window, notice.querySelector('button'));
  assert.equal(tab.container.querySelectorAll('[data-testid="esc-focus-ambiguous"]').length, 0);
});

// data_apply.test.mjs pins the marker itself: it is set only when a value lands.
test("arrival is read from data.js's first-success marker, so a payload assigned without applyKey keeps the focus waiting", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const focused = row('5');
  const tab = focusedTab(harness, { queue: PA, id: focused.id });
  const payload = () => escalationsPayload([{ project: PA, rows: [focused] }]);

  window.DF_DATA.ESCALATIONS = payload();
  tab.rerender();
  assert.ok(!(window.DF_DATA.__loaded && window.DF_DATA.__loaded.ESCALATIONS), 'precondition: no marker without applyKey');
  oneByTestId(tab.container, 'esc-focus-pending');
  assert.equal(dialogCount(tab.container), 0);
  assert.deepEqual(tab.consumed, []);

  // A poll lands a new object, as applyKey's replacement does.
  seedEscalations(window, payload());
  tab.rerender();
  assert.equal(dialogCount(tab.container), 1);
});

for (const global of ['DF_ESCALATION_VIEWS', 'DF_ESCALATION_FOCUS']) {
  test(`tab_escalations.jsx refuses to load without window.${global}`, () => {
    assertRefusesToLoad('tab_escalations.jsx', global);
  });
}
