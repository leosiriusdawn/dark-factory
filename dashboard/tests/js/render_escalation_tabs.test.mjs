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

// ── The Escalation-analytics tab ─────────────────────────────────────────
// Chart-level facts are read from the props each DF_CHARTS component is
// handed, recorded by wrapping it before mount: the tab reads C.X at render
// time, so the wrapper sees every chart it draws. The payload's generated_at is
// 2026-10-14T10:00Z, so its 7d window starts 2026-10-07 and its 28d window
// 2026-09-16.

const ANALYTICS_PATH = '/api/v2/dashboard/escalation-analytics';
const D7 = '2026-10-10';
const D28 = '2026-09-20';
const D_OLD = '2026-08-01';
const RECORDED = ['LineChart', 'StackedAreaChart', 'MarkedChart', 'Sparkline', 'Donut'];

function recordCharts(window) {
  const C = window.DF_CHARTS;
  const seen = Object.fromEntries(RECORDED.map(name => [name, []]));
  for (const name of RECORDED) {
    const real = C[name];
    C[name] = props => {
      seen[name].push(props);
      return window.React.createElement(real, props);
    };
  }
  return seen;
}

function seedAnalytics(window, projects, options = {}) {
  seedDashboardData(window, {
    ESCALATION_ANALYTICS: escalationAnalytics(projects, options),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ESCALATION_ANALYTICS']),
  });
}

function mountAnalytics(harness, projects, options = {}, props = {}) {
  seedAnalytics(harness.window, projects, options);
  return harness.mount(harness.window.DF_TABS.EscalationAnalyticsTab, { projectFilter: [], ...props });
}

// The last-recorded props of the one chart `pick` selects, among `list`.
function lastOf(list, pick, what) {
  const found = list.filter(pick);
  assert.ok(found.length > 0, `no ${what} was drawn`);
  return found.at(-1);
}

// A list the window built has the window's Array prototype, which
// deepStrictEqual refuses to equate with node's: compare a node copy.
const own = list => [...list];

const isDateLabelled = props => (props.labels || []).every(label => /^\d{4}-\d{2}-\d{2}$/.test(label));
const originChart = seen => lastOf(seen.StackedAreaChart, isDateLabelled, 'Origin chart');
const tierChart = seen => lastOf(seen.StackedAreaChart, props => (props.labels || []).some(l => /-W\d\d$/.test(l)), 'tier-absorption chart');
const lineKeyed = (seen, key) => lastOf(seen.LineChart, props => props.series.some(s => s.key === key), `'${key}' line chart`);

function originOf(dates) {
  return { daily_by_source: Object.fromEntries(dates.map((d, i) => [d, { implementer: i + 1 }])), sources: [] };
}

test('data.js polls /escalation-analytics into ESCALATION_ANALYTICS at every window, never through a ?window= variant', t => {
  const harness = openWindow(t);
  const { window } = harness;
  for (const win of ['24h', '7d']) {
    const endpoints = window.DF_DATA_LOADER.endpointsFor(win);
    assert.ok('ESCALATION_ANALYTICS' in endpoints[ANALYTICS_PATH], `${win}: /escalation-analytics does not land ESCALATION_ANALYTICS`);
    const windowed = Object.entries(endpoints).filter(([url, specs]) => url.includes('?window=') && 'ESCALATION_ANALYTICS' in specs);
    assert.deepEqual(windowed, [], `${win}: a windowed url lands ESCALATION_ANALYTICS`);
  }
  const seed = window.DF_DATA.ESCALATION_ANALYTICS;
  for (const key of ['generated_at', 'parse_failures', 'regime_markers', 'per_project']) assert.ok(key in seed, `the seed has no ${key}`);

  const { container } = harness.mount(window.DF_TABS.EscalationAnalyticsTab, { projectFilter: [] });
  assert.equal(groupHeads(container).length, 0, 'the seed draws a group');
  assert.ok(!container.textContent.includes('parse failure'), container.textContent);
});

test("DF_TABS gains EscalationAnalyticsTab beside tabs.jsx's components, one group per project, with parse failures counted only above 0", t => {
  const harness = openWindow(t);
  const { DF_TABS } = harness.window;
  assert.equal(typeof DF_TABS.EscalationAnalyticsTab, 'function');
  assert.equal(typeof DF_TABS.OrchTab, 'function', "the export must add to tabs.jsx's object, not replace it");

  const handle = mountAnalytics(harness, [{ project: PA }, { project: PB }], { parseFailures: 2 });
  assert.deepEqual(groupLabels(handle.container), [PA, PB]);
  assert.ok(handle.container.textContent.includes('⚠ 2 parse failures'), handle.container.textContent);

  seedAnalytics(harness.window, [{ project: PA }], { parseFailures: 0 });
  handle.rerender({ projectFilter: [] });
  assert.ok(!handle.container.textContent.includes('parse failure'), handle.container.textContent);
});

test("the rail's Analytics entry carries its glyph and no count, and its toolbar offers no search or agents but narrows by project", t => {
  const page = openPage(t, window => {
    seedDashboardData(window, {
      ESCALATION_ANALYTICS: escalationAnalytics([{ project: PA }, { project: PB }]),
      PROJECTS: [projectRow(PA), projectRow(PB)],
      __receipt: receiptsFor(window.DF_DATA_LOADER, ['ESCALATION_ANALYTICS', 'PROJECTS']),
    });
  });
  const { window, root } = page;
  const entry = railButton(root, 'Analytics');
  assert.ok(entry.querySelector('.glyph svg'), 'the Analytics entry draws no glyph');
  assert.ok(!entry.querySelector('.count'), 'the Analytics entry draws a count');

  openTab(page, 'Analytics');
  assert.deepEqual(groupLabels(root), [PA, PB]);
  assert.ok(!root.querySelector('.toolbar .search-input'), 'the Analytics toolbar draws a search input');
  assert.ok(!toolbarControl(root, 'agent'), 'the Analytics toolbar draws an agent filter');

  const projects = toolbarControl(root, 'project');
  click(window, projects);
  const choice = [...projects.parentElement.querySelectorAll('label')].find(label => label.textContent === PB);
  click(window, choice.querySelector('input[type="checkbox"]'));
  assert.deepEqual(groupLabels(root), [PA]);
  assert.deepEqual(page.consoleErrors, []);
});

test('the window toggle defaults to 28d, slices the Origin chart on generated_at, and is stored only away from 28d', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const seen = recordCharts(window);
  const handle = mountAnalytics(harness, [{ project: PA, origin: originOf([D_OLD, D28, D7]) }]);
  const toggle = [...handle.container.querySelectorAll('.seg button')];
  assert.deepEqual(toggle.map(button => button.textContent), ['7d', '28d', 'All']);
  assert.deepEqual(toggle.filter(button => button.classList.contains('on')).map(button => button.textContent), ['28d']);
  assert.deepEqual(own(originChart(seen).labels), [D28, D7]);

  click(window, buttonReading(handle.container, '7d'));
  assert.deepEqual(own(originChart(seen).labels), [D7]);
  assert.equal(storedValue(window, 'df.escanalytics.window'), '7d');

  const realNow = window.Date.now();
  window.Date.now = () => realNow + 365 * 86400000;
  handle.rerender({ projectFilter: [] });
  assert.deepEqual(own(originChart(seen).labels), [D7], 'the window moved with the browser clock');

  click(window, buttonReading(handle.container, '28d'));
  assert.equal(window.localStorage.getItem('df.escanalytics.window'), null, 'the default window is stored');
});

test("the Origin panel folds the long tail into 'other', orders its table by benign count, and draws each row's classes", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const seen = recordCharts(window);
  const names = Array.from({ length: 12 }, (_, i) => `src${String(i).padStart(2, '0')}`);
  const daily = { [D7]: Object.fromEntries(names.map((name, i) => [name, i + 1])) };
  const sources = [
    { source: 'loud', filings: 50, classes: { benign: 5, actionable: 40, 'moot-terminal-subject': 5 }, classified: 50,
      stamped_share: 0.25, predictably_benign: false, daily_spark: [1, 4, 2] },
    { source: 'quiet', filings: 20, classes: { benign: 18, actionable: 2 }, classified: 20,
      stamped_share: 0.9, predictably_benign: true, daily_spark: [3, 1, 2] },
  ];
  const { container } = mountAnalytics(harness, [{ project: PA, origin: { daily_by_source: daily, sources } }]);

  const { stacks } = originChart(seen);
  assert.equal(stacks.at(-1).key, 'other');
  const kept = new Set(stacks.slice(0, -1).map(stack => stack.key));
  assert.ok(kept.size > 0 && kept.size < names.length, 'precondition: some sources are kept and some folded');
  const folded = names.filter(name => !kept.has(name));
  assert.deepEqual(own(stacks.at(-1).values), [folded.reduce((sum, name) => sum + daily[D7][name], 0)]);

  const table = [...container.querySelectorAll('table.tbl')].find(tbl => tbl.querySelector('th')?.textContent === 'Source');
  const rows = [...table.querySelectorAll('tbody tr')];
  assert.deepEqual(rows.map(tr => tr.children[0].textContent), ['quiet', 'loud'], 'rows are not ordered by benign count');
  const { resolutionSegments } = window.DF_ESCALATION_VIEWS;
  for (const [tr, source] of [[rows[0], sources[1]], [rows[1], sources[0]]]) {
    const segments = [...tr.children[2].querySelectorAll('div[title] > div[title]')].map(seg => seg.getAttribute('title'));
    assert.deepEqual(segments, own(resolutionSegments(source.classes).map(seg => `${seg.cls} ${seg.n}`)), source.source);
    const stamped = Math.round(source.stamped_share * 100);
    assert.equal(tr.children[3].textContent, `${stamped}% / ${100 - stamped}%`);
    assert.ok(tr.children[4].querySelector('svg'), `${source.source}'s trend cell draws no sparkline`);
    assert.equal(tr.children[5].textContent, source.predictably_benign ? 'predictably benign' : '');
  }
});

test('the Lifespan panel draws a tile per level, an ECDF per tier with the 6h mark, open items by age and triage only when served', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { fmtUptime } = window.DF_SHELL;
  const seen = recordCharts(window);
  const percentiles = { 1: { p50: 600, p90: 1200 }, 2: { p50: 7200, p90: 86400 } };
  const triage = { count: 2, filed_to_triaged: { p50: 60, p90: 120 }, triaged_to_resolved: { p50: 540, p90: 900 } };
  const samples = [[D7, 'steward', 1, 600], [D7, 'cascade', 1, 3600], [D7, 'a-tier-nobody-knows', 2, 7200]];
  const openItems = [
    openEscalationItem({ id: 'esc-young', taskId: '1', ageSecs: 100 }),
    openEscalationItem({ id: 'esc-old', taskId: '2', ageSecs: 50000, breach6h: true }),
    openEscalationItem({ id: 'esc-mid', taskId: '3', ageSecs: 3000 }),
  ];
  const { container } = mountAnalytics(harness, [
    { project: PA, samples, openItems, lifespan: { percentiles_by_level: percentiles, triage_segments: triage } },
    { project: PB },
  ]);
  const panelA = group(container, PA);

  for (const [level, pct] of Object.entries(percentiles)) {
    assert.equal(tileValue(panelA, `L${level} resolution time`), fmtUptime(pct.p50));
  }
  const ecdf = lastOf(seen.LineChart, props => !isDateLabelled(props), 'ECDF');
  assert.deepEqual(own(ecdf.series.map(s => s.key)).sort(), ['cascade', 'other-auto', 'steward']);
  const marked = lastOf(seen.MarkedChart, props => props.children.props.series === ecdf.series, 'ECDF MarkedChart');
  assert.deepEqual(own(marked.marks.map(mark => mark.label)), ['6h']);

  const items = [...panelA.querySelectorAll('table.tbl')].find(tbl => tbl.querySelector('th')?.textContent === 'ID');
  const itemRows = [...items.querySelectorAll('tbody tr')];
  assert.deepEqual(itemRows.map(tr => tr.children[0].textContent), ['esc-old', 'esc-mid', 'esc-young']);
  assert.deepEqual(itemRows.map(tr => tr.children[3].textContent.includes('6h+')), [true, false, false]);

  assert.ok(panelA.textContent.includes(`Filed→triaged ${fmtUptime(triage.filed_to_triaged.p50)} p50`), panelA.textContent);
  assert.ok(!group(container, PB).textContent.includes('Filed→triaged'), 'triage renders without triage_segments');
});

test('the Workflow panel normalises tier absorption per week, draws the volume spark, the action donut and the churn and ratio lines', t => {
  const harness = openWindow(t);
  const { window } = harness;
  window.localStorage.setItem('df.escanalytics.window', JSON.stringify('all'));
  const seen = recordCharts(window);
  const tierWeekly = { '2026-W40': { steward: 2 }, '2026-W41': { steward: 3, cascade: 1, 'a-tier-nobody-knows': 1 } };
  const workflow = {
    tier_weekly: tierWeekly,
    action_mix: { rebase: 3, retry: 2 },
    churn_daily: { [D28]: 1, [D7]: 2 },
    esc_per_done_daily: [{ date: D28, filings: 2, done: 1, ratio: 2 }, { date: D7, filings: 3, done: 3, ratio: 1 }],
    done_counts_read: true,
    flow_daily: [],
  };
  const { container } = mountAnalytics(harness, [{ project: PA, workflow, terminal: 7 }]);

  const { stacks, labels } = tierChart(seen);
  assert.deepEqual(own(labels), Object.keys(tierWeekly).sort());
  labels.forEach((week, w) => {
    const total = stacks.reduce((sum, stack) => sum + stack.values[w], 0);
    assert.ok(Math.abs(total - 1) < 1e-9, `${week}'s bands sum to ${total}`);
  });
  const weekTotals = labels.map(week => Object.values(tierWeekly[week]).reduce((sum, n) => sum + n, 0));
  assert.ok(seen.Sparkline.some(props => JSON.stringify(props.values) === JSON.stringify(weekTotals)), 'no total-volume sparkline');

  assert.equal(seen.Donut.length > 0, true, 'no action-mix donut');
  assert.ok(container.textContent.includes('of 7 terminal'), container.textContent);
  const churnDates = Object.keys(workflow.churn_daily).sort();
  const churn = lineKeyed(seen, 'churn');
  assert.deepEqual(own(churn.labels), churnDates);
  assert.deepEqual(own(churn.series[0].values), churnDates.map(d => workflow.churn_daily[d]));
  const ratio = lineKeyed(seen, 'ratio');
  assert.deepEqual(own(ratio.series[0].values), workflow.esc_per_done_daily.map(r => r.ratio));
});

test("the esc-per-done chart keeps a day with no ratio as a hole, never compacting the series", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const seen = recordCharts(window);
  const rows = [
    { date: '2026-10-08', filings: 2, done: 1, ratio: 2 },
    { date: '2026-10-09', filings: 1, done: 0, ratio: null },
    { date: D7, filings: 3, done: 3, ratio: 1 },
  ];
  mountAnalytics(harness, [{ project: PA, workflow: { esc_per_done_daily: rows, done_counts_read: true, flow_daily: [] } }]);

  const ratio = lineKeyed(seen, 'ratio');
  assert.deepEqual(own(ratio.labels), rows.map(r => r.date));
  assert.deepEqual(own(ratio.series[0].values), [2, null, 1]);
});

test('tab_escalation_analytics.jsx refuses to load without window.DF_ESCALATION_VIEWS', () => {
  assertRefusesToLoad('tab_escalation_analytics.jsx', 'DF_ESCALATION_VIEWS');
});

test('the analytics caption states the age of the open-in-history walk at the browser clock', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const instant = Date.now() + 25 * 60000;
  window.Date.now = () => instant;
  const { container } = mountAnalytics(harness, [
    { project: PA, views: { queue_pending: wireDatum(1), open_in_history: wireDatum(3) } },
  ]);
  const { corpusAgeCaption, openInHistoryOver } = window.DF_ESCALATION_VIEWS;
  const expected = corpusAgeCaption(openInHistoryOver(window.DF_DATA, null), instant);
  assert.ok(expected && !expected.includes('unknown'), `precondition: the walk has a known age to state: ${expected}`);

  const caption = container.querySelector('span[title="When the escalation queues were last walked"]');
  assert.equal(caption?.textContent, expected);
});

// ── The lifecycle flow diagram ───────────────────────────────────────────
// Its geometry is esc_flow_layout.test.mjs's; here, its mount in the Workflow
// panel and the window it is fed.

test("the Workflow panel's flow slot draws LifecycleFlowDiagram over the in-window flow rows only", t => {
  const harness = openWindow(t);
  const { window } = harness;
  assert.equal(typeof window.DF_ESC_FLOW.LifecycleFlowDiagram, 'function');
  const flow = [
    { date: D7, source: 'implementer', level: 1, tier: 'steward', class: 'benign', n: 3 },
    { date: D28, source: 'reviewer', level: 2, tier: 'cascade', class: 'actionable', n: 1 },
    { date: D_OLD, source: 'implementer', level: 1, tier: 'reaper-sweep', class: 'benign', n: 9 },
  ];
  const { container } = mountAnalytics(harness, [{ project: PA, workflow: { flow_daily: flow } }]);

  const slot = container.querySelector('.esc-flow-slot');
  assert.ok(slot && slot.querySelector('svg'), 'the flow slot draws no diagram');
  const texts = [...slot.querySelectorAll('text')].map(text => text.textContent);
  const model = window.DF_ESC_FLOW_LAYOUT.aggregateFlow(flow.filter(r => r.date !== D_OLD));
  const tierNodes = model.columns[2].map(node => node.label ?? node.id);
  assert.deepEqual([...tierNodes].sort(), ['cascade', 'steward'], 'precondition: the in-window tiers');
  for (const tier of tierNodes) assert.ok(texts.some(text => text.startsWith(`${tier} (`)), `no node for ${tier}: ${texts.join(' | ')}`);
  assert.ok(!texts.some(text => text.startsWith('reaper-sweep')), 'a row older than the window reached the diagram');
});

test('a window with no flow rows says so inside the flow slot', t => {
  const harness = openWindow(t);
  const { container } = mountAnalytics(harness, [{ project: PA, workflow: { flow_daily: [] } }]);
  assert.equal(container.querySelector('.esc-flow-slot')?.textContent, 'No lifecycle flow in this window.');
});
