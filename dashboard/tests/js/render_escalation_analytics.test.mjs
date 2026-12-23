// The Escalation-analytics tab (tab_escalation_analytics.jsx) and its
// lifecycle flow diagram (esc_flow_diagram.jsx), rendered in a jsdom window
// (dom_harness.mjs): the seed, the groups and parse-failure count, the rail
// entry and toolbar, the window toggle, the Origin, Lifespan and Workflow
// panels, the corpus-age caption and the flow slot. Nothing is read from script
// text. A derived reading is computed by calling the classic-script helpers
// (DF_ESCALATION_VIEWS, DF_ESC_FLOW_LAYOUT, DF_SHELL) on the same fixture. A
// literal is written out only where the literal is itself the behaviour under
// test (a row order, a hole kept in a series, the tab's own wording).
//
// This file and render_escalation_tabs.test.mjs replaced the source-text
// modules test_tab_escalation_analytics.py and test_esc_flow_diagram.py.
// Behaviours rendered elsewhere are not repeated here: the open-item pinning
// chip (jsx_render.test.mjs), the time charts' regime markers
// (jsx_render_quality.test.mjs), the flow diagram's geometry
// (esc_flow_layout.test.mjs), the stored window's persistence policy
// (render_persisted_state_consumers.test.mjs) and the route the tab polls
// (test_api_escalation_analytics.py).
import { test } from 'node:test';
import assert from 'node:assert/strict';

import {
  assertRefusesToLoad,
  buttonReading,
  click,
  group,
  groupHeads,
  groupLabels,
  openPage,
  openTab,
  openWindow,
  railButton,
  statTile,
  storedValue,
  toolbarControl,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  escalationAnalytics,
  openEscalationItem,
  projectRow,
  receiptsFor,
  wireDatum,
} from './wire_fixtures.mjs';

const PA = 'pa';
const PB = 'pb';

// ── Fixtures and readers ─────────────────────────────────────────────────
// Assertions compare text, counts and booleans, never a DOM element: a failing
// assert.equal on a jsdom element inspects the whole window to print its diff.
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
    assert.equal(statTile(panelA, `L${level} resolution time`).querySelector('.val').textContent, fmtUptime(pct.p50));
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

// The geometry memo: a hover, or a poll re-delivering the same rows, reuses
// the aggregated layout; a poll with changed rows redraws exactly as a fresh
// mount does. aggregateFlow is counted through its public classic-script seam,
// which esc_flow_diagram.jsx looks up at call time.

const FLOW_ROWS = [
  { date: D7, source: 'implementer', level: 1, tier: 'steward', class: 'benign', n: 3 },
  { date: D7, source: 'reviewer', level: 2, tier: 'cascade', class: 'actionable', n: 2 },
  { date: D28, source: 'implementer', level: 2, tier: 'cascade', class: 'benign', n: 1 },
];

function countAggregateFlow(window) {
  const layout = window.DF_ESC_FLOW_LAYOUT;
  const real = layout.aggregateFlow;
  const counter = { calls: 0 };
  layout.aggregateFlow = rows => {
    counter.calls += 1;
    return real(rows);
  };
  return counter;
}

function mountFlow(harness, rows) {
  return harness.mount(harness.window.DF_ESC_FLOW.LifecycleFlowDiagram, { flowDaily: rows });
}

test('hovering a ribbon highlights it without re-aggregating the flow', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const counter = countAggregateFlow(window);
  const { container } = mountFlow(harness, FLOW_ROWS);
  const ribbons = [...container.querySelectorAll('g > path')];
  assert.ok(ribbons.length > 1, 'precondition: several ribbons are drawn');
  const calls = counter.calls;

  window.React.act(() => ribbons[1].dispatchEvent(new window.MouseEvent('mouseover', { bubbles: true })));
  assert.equal(container.querySelectorAll('g > path')[1].getAttribute('fill-opacity'), '0.8');
  assert.equal(counter.calls, calls, 'a hover re-ran aggregateFlow');
});

test('a poll re-delivering the same flow rows reuses the geometry and leaves the markup unchanged', t => {
  const harness = openWindow(t);
  const counter = countAggregateFlow(harness.window);
  const handle = mountFlow(harness, FLOW_ROWS);
  const before = handle.container.innerHTML;
  const calls = counter.calls;

  handle.rerender({ flowDaily: JSON.parse(JSON.stringify(FLOW_ROWS)) });
  assert.equal(counter.calls, calls, 'an equal-content poll re-ran aggregateFlow');
  assert.equal(handle.container.innerHTML, before);
});

test('a poll changing the flow rows redraws exactly as a fresh mount over them', t => {
  const harness = openWindow(t);
  const handle = mountFlow(harness, FLOW_ROWS);
  const before = handle.container.innerHTML;
  const changed = JSON.parse(JSON.stringify(FLOW_ROWS));
  changed[0].n = 7;
  changed.push({ date: D7, source: 'implementer', level: 1, tier: 'reaper-sweep', class: 'benign', n: 2 });

  handle.rerender({ flowDaily: changed });
  assert.notEqual(handle.container.innerHTML, before, 'the changed rows drew nothing new');
  assert.equal(handle.container.innerHTML, mountFlow(harness, changed).container.innerHTML);
});

test('esc_flow_diagram.jsx refuses to load without window.DF_VALUE_MEMO', () => {
  assertRefusesToLoad('esc_flow_diagram.jsx', 'DF_VALUE_MEMO');
});
