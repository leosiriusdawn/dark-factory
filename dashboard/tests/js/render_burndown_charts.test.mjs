// The Burndown tab and the chart primitives, rendered in a jsdom window
// (dom_harness.mjs): which series each burndown chart and spark draws, over
// which labels, from which served Datum. Every expected value comes from the
// public globals (DF_CHARTS, DF_BURNDOWN_BANDS, DF_SPARK_PATH, DF_TASK_VOCAB,
// DF_SHELL) over the seeded DF_DATA, usually by mounting the same DF_CHARTS
// component directly on the props a correct call site would pass; never from
// script text.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { isDeepStrictEqual } from 'node:util';

import {
  assertRefusesToLoad,
  chartRecorder,
  click,
  group,
  openPage,
  openTab,
  openWindow,
  own,
  panelTitled,
  statTile,
  styledColor,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  burndownBlock,
  burndownProjectBlock,
  escalationAnalytics,
  memoryOps,
  mergeQueueBlock,
  orchestratorRow,
  projectRow,
  receiptsFor,
  taskCensus,
  taskRow,
  tasksSnapshotEntry,
} from './wire_fixtures.mjs';

// ── Readers ──

// Each drawn path's geometry and paint, in document order.
function pathMarks(root) {
  return [...root.querySelectorAll('svg path')].map(path => ({
    d: path.getAttribute('d'),
    fill: path.getAttribute('fill'),
    stroke: path.getAttribute('stroke'),
  }));
}

function pathData(root) {
  return [...root.querySelectorAll('svg path')].map(path => path.getAttribute('d'));
}

function yTickLabels(container) {
  return [...container.querySelectorAll('svg text[text-anchor="end"]')].map(text => text.textContent);
}

// The plot box, read back from the gridlines: floor is the lowest (largest y1),
// top the highest; x0 and width are where they start and how far they run.
function chartFrame(svg) {
  const lines = [...svg.querySelectorAll('line')];
  assert.ok(lines.length > 0, 'the chart drew no gridlines to read its frame from');
  const ys = lines.map(line => Number(line.getAttribute('y1')));
  const x1 = Number(lines[0].getAttribute('x1'));
  return { floor: Math.max(...ys), top: Math.min(...ys), x0: x1, width: Number(lines[0].getAttribute('x2')) - x1 };
}

function viewBoxHeight(svg) {
  return Number(svg.getAttribute('viewBox').split(' ')[3]);
}

// The innermost element under `container` whose text starts with `prefix`:
// a caption, not the wrapper that happens to begin with it.
function captionNode(container, prefix) {
  const starts = element => element.textContent.startsWith(prefix);
  const found = [...container.querySelectorAll('*')].filter(
    element => starts(element) && ![...element.children].some(starts),
  );
  assert.equal(found.length, 1, `expected exactly one element captioned "${prefix}…", found ${found.length}`);
  return found[0];
}

// The first svg after the `prefix` caption, in document order; with
// `withTicks`, the first one carrying y-tick labels (a chart, not a spark).
function svgAfter(container, prefix, { withTicks = false } = {}) {
  const caption = captionNode(container, prefix);
  const svg = [...container.querySelectorAll('svg')].find(
    candidate =>
      caption.compareDocumentPosition(candidate) & caption.ownerDocument.defaultView.Node.DOCUMENT_POSITION_FOLLOWING &&
      (!withTicks || candidate.querySelector('text[text-anchor="end"]')),
  );
  assert.ok(svg, `nothing is drawn after the "${prefix}" caption`);
  return svg;
}

// The paths a DF_CHARTS component draws mounted directly on `props`.
function referenceMarks(harness, name, props) {
  const marks = pathMarks(harness.mount(harness.window.DF_CHARTS[name], props).container);
  assert.ok(marks.length > 0, `a reference ${name} drew nothing, so a match would prove nothing`);
  return marks;
}

// ── The Burndown tab ──

const P = 'p';
const BURN_PROPS = { projectFilter: [], displayWindow: '24h' };
const VERDICT = { alarm: false, cap: 4, peak: 6, breachCount: 0 };

// The aggregate and the project differ in sample count and in every value,
// and each member has its own slope and curvature, so a chart handed another
// block's labels or values, another member's series, or one velocity in place
// of another draws different paths. (A Sparkline scales each series to its own
// extent, so members that differed only in slope would draw alike.)
const AGGREGATE_SAMPLES = 5;
const PROJECT_SAMPLES = 3;
const AGGREGATE_SERIES = (member, sample) => (member + 1) * (sample + 1) + member * sample * sample;
const PROJECT_SERIES = (member, sample) => AGGREGATE_SERIES(member, sample) + 50;

// `aggregate` and `project` rewrite the built blocks.
// The receipt is stamped at the WINDOW's clock, as data.js stamps it, so a
// served Datum's displayed age counts on from it when that clock moves.
function burnSeed(window, { aggregate = block => block, project = block => block } = {}) {
  const vocab = window.DF_TASK_VOCAB;
  const receipt = receiptsFor(window.DF_DATA_LOADER, ['BURNDOWN', 'PROJECTS']);
  for (const entry of Object.values(receipt)) entry.receivedAt = window.Date.now();
  return {
    PROJECTS: [projectRow(P)],
    BURNDOWN: aggregate(burndownBlock(vocab, AGGREGATE_SAMPLES, { ...VERDICT, projects: [] }, { series: AGGREGATE_SERIES })),
    BURNDOWN_BY_PROJECT: {
      [P]: project(burndownProjectBlock(vocab, PROJECT_SAMPLES, AGGREGATE_SAMPLES, VERDICT, { series: PROJECT_SERIES })),
    },
    __receipt: receipt,
  };
}

function mountBurnTab(harness, seed = burnSeed(harness.window)) {
  seedDashboardData(harness.window, seed);
  return harness.mount(harness.window.DF_TABS.BurnTab, BURN_PROPS).container;
}

function showPerProject(window, container) {
  const button = [...container.querySelectorAll('.seg button')].find(b => b.textContent === 'Per project');
  assert.ok(button, 'BurnTab rendered no Per project view switch');
  click(window, button);
}

// The project's own labels are the union's newest PROJECT_SAMPLES, stated from
// the seed rather than through projectBurndownBlock, the decoder under test.
const ownLabels = window => window.DF_DATA.BURNDOWN.labels.slice(AGGREGATE_SAMPLES - PROJECT_SAMPLES);

function smoothSecsFor(window, displayWindow = BURN_PROPS.displayWindow) {
  const { defaultSmoothingForWindow, smoothingLabelToSeconds } = window.DF_CHARTS;
  return smoothingLabelToSeconds(defaultSmoothingForWindow(displayWindow));
}

function statusMixSvg(container) {
  const panels = [...container.querySelectorAll('.panel')].filter(panel =>
    panel.querySelector(':scope > .panel-head > .title')?.textContent.startsWith('Status mix'),
  );
  assert.equal(panels.length, 1, 'expected exactly one Status mix panel in the rendered view');
  const svg = panels[0].querySelector('svg');
  assert.ok(svg, 'the Status mix panel drew no chart');
  return svg;
}

const BURN_VIEWS = [
  {
    view: 'aggregate',
    show() {},
    block: window => window.DF_DATA.BURNDOWN,
    labels: window => window.DF_DATA.BURNDOWN.labels,
  },
  {
    view: 'per-project',
    show: showPerProject,
    block: window => window.DF_DATA.BURNDOWN_BY_PROJECT[P],
    labels: ownLabels,
  },
];

for (const { view, show, block, labels } of BURN_VIEWS) {
  test(`tabs.jsx::BurnTab ${view} Status mix draws its own block's cumulative bands over its own labels`, t => {
    const harness = openWindow(t);
    const container = mountBurnTab(harness);
    show(harness.window, container);
    const svg = statusMixSvg(container);

    const { DF_CHARTS, DF_BURNDOWN_BANDS, DF_SHELL } = harness.window;
    const expected = referenceMarks(harness, 'StackedAreaChart', {
      labels: labels(harness.window),
      stacks: DF_BURNDOWN_BANDS.burndownStacks(block(harness.window), DF_CHARTS.PALETTE),
      height: viewBoxHeight(svg),
      countAxis: true,
      formatX: DF_SHELL.fmtDateTime,
    });
    assert.deepEqual(
      pathMarks(svg),
      expected,
      `the ${view} Status mix must draw burndownStacks of its own block, raw, over its own ${labels(harness.window).length} labels`,
    );
  });
}

const BURN_TILES = ['Net velocity', 'Completed (window)', 'Pending', 'Forecast clear'];

function tileSpark(container, label) {
  return statTile(container, label).querySelector('.spark');
}

test('tabs.jsx::BurnTab aggregate tiles each spark their own series: velocity derived, the rest cumulative', t => {
  const harness = openWindow(t);
  const container = mountBurnTab(harness);
  const { PALETTE, deriveVelocitySeries } = harness.window.DF_CHARTS;
  const b = harness.window.DF_DATA.BURNDOWN;

  const tileGrid = container.querySelector('.grid.cols-4');
  assert.deepEqual(
    [...tileGrid.querySelectorAll('.kpi .lbl')].map(lbl => lbl.firstChild.textContent).sort(),
    [...BURN_TILES].sort(),
  );

  const velocity = deriveVelocitySeries(b.done, b.labels, smoothSecsFor(harness.window));
  const expected = {
    'Net velocity': referenceMarks(harness, 'Sparkline', { values: velocity, color: PALETTE.ok }),
    'Completed (window)': referenceMarks(harness, 'Sparkline', { values: b.done, color: PALETTE.ok }),
    Pending: referenceMarks(harness, 'Sparkline', { values: b.pending, color: PALETTE.warn }),
    'Forecast clear': referenceMarks(harness, 'Sparkline', { values: b.pending, color: PALETTE.ok }),
  };
  assert.notDeepEqual(expected['Net velocity'], expected['Completed (window)'], 'the fixture cannot tell velocity from the cumulative series');
  for (const label of BURN_TILES) {
    assert.deepEqual(pathMarks(tileSpark(container, label)), expected[label], `the ${label} tile sparks the wrong series`);
  }
});

test("tabs.jsx::BurnTab per-project Velocity panel sparks the derived velocity of the project's own done and pending", t => {
  const harness = openWindow(t);
  const container = mountBurnTab(harness);
  showPerProject(harness.window, container);
  const { PALETTE, deriveVelocitySeries } = harness.window.DF_CHARTS;
  const pb = harness.window.DF_DATA.BURNDOWN_BY_PROJECT[P];
  const smoothSecs = smoothSecsFor(harness.window);

  const completion = referenceMarks(harness, 'Sparkline', {
    values: deriveVelocitySeries(pb.done, ownLabels(harness.window), smoothSecs),
    color: PALETTE.ok,
  });
  const backlog = referenceMarks(harness, 'Sparkline', {
    values: deriveVelocitySeries(pb.pending, ownLabels(harness.window), smoothSecs),
    color: PALETTE.warn,
  });
  assert.notDeepEqual(completion.map(mark => mark.d), backlog.map(mark => mark.d), 'the fixture cannot tell done velocity from pending velocity');

  const panel = panelTitled(group(container, P), 'Velocity');
  assert.deepEqual(pathMarks(svgAfter(panel, 'Completion trend')), completion);
  assert.deepEqual(pathMarks(svgAfter(panel, 'Backlog change rate')), backlog);
});

const R_AGG = 'aggregate carried forward from the last sample';
const R_FC = 'forecast carried forward from the last sample';
const R_P = 'project carried forward from the last sample';

function staleSeed(window) {
  return burnSeed(window, {
    aggregate: b => ({
      ...b,
      latest: { ...b.latest, state: 'stale', reason: R_AGG },
      forecast: { ...b.forecast, state: 'stale', reason: R_FC },
    }),
    project: pb => ({ ...pb, latest: { ...pb.latest, state: 'stale', reason: R_P } }),
  });
}

test('tabs.jsx::BurnTab aggregate tiles and summary cells read the served latest and forecast Datums', t => {
  const harness = openWindow(t);
  const container = mountBurnTab(harness, staleSeed(harness.window));

  for (const label of ['Net velocity', 'Completed (window)', 'Pending']) {
    assert.equal(statTile(container, label).querySelector('.val').title, R_AGG, `the ${label} tile must carry the served latest Datum's reason`);
  }
  assert.equal(statTile(container, 'Forecast clear').querySelector('.val').title, R_FC);

  const table = panelTitled(container, 'Per project · summary').querySelector('table');
  const headers = [...table.querySelectorAll('thead th')].map(th => th.textContent);
  const row = [...table.querySelectorAll('tbody tr')].find(tr => tr.querySelector('td')?.textContent === P);
  assert.ok(row, `the summary table has no row for ${P}`);
  for (const column of ['Completed', 'Running', 'Blocked', 'Pending', 'Held']) {
    const cell = row.querySelectorAll('td')[headers.indexOf(column)];
    assert.ok(cell, `the summary table has no ${column} column`);
    assert.equal(cell.firstElementChild?.title, R_P, `the ${P} ${column} cell must read the project's served latest Datum`);
  }
});

test("tabs.jsx::BurnTab per-project pips and Velocity readings read the project's served latest Datum", t => {
  const harness = openWindow(t);
  const container = mountBurnTab(harness, staleSeed(harness.window));
  showPerProject(harness.window, container);
  const projectGroup = group(container, P);

  const pips = [...projectGroup.querySelectorAll('.proj-head .pip')];
  assert.ok(pips.length >= 4, `the ${P} group summary draws ${pips.length} pips`);
  for (const pip of pips) {
    assert.equal(pip.title, R_P, `the pip "${pip.textContent}" must read the project's served latest Datum`);
  }
  const readings = [...panelTitled(projectGroup, 'Velocity').querySelectorAll('.mono > span')];
  assert.equal(readings.length, 2, 'the Velocity panel draws a velocity and a pending reading');
  for (const reading of readings) {
    assert.equal(reading.title, R_P, `the Velocity reading "${reading.textContent}" must read the project's served latest Datum`);
  }
});

test('tabs.jsx::BurnTab renders a burndown block with no latest Datum as a hole saying so', t => {
  const harness = openWindow(t);
  const container = mountBurnTab(harness, burnSeed(harness.window, { aggregate: ({ latest: _latest, ...b }) => b }));

  const val = statTile(container, 'Net velocity').querySelector('.val');
  assert.equal(val.firstChild.textContent, harness.window.DF_DATUM.EM_DASH);
  assert.equal(val.title, 'the burndown payload has no latest Datum');
});

for (const [shape, forecast] of [
  ['a range', { forecast_low: 1, forecast_high: 2 }],
  ['agreeing ends', { forecast_low: 3, forecast_high: 3 }],
]) {
  test(`tabs.jsx::BurnTab Forecast clear tile reads the served forecast as forecastText gives it, for ${shape}`, t => {
    const harness = openWindow(t);
    const container = mountBurnTab(harness, burnSeed(harness.window, {
      aggregate: b => ({ ...b, forecast: { ...b.forecast, value: forecast } }),
    }));

    const tile = statTile(container, 'Forecast clear');
    assert.equal(tile.querySelector('.val').textContent, harness.window.DF_BURNDOWN_BANDS.forecastText(forecast));
    const hint = tile.querySelector('.lbl').textContent;
    assert.ok(hint.includes('backlog drain') && hint.includes('not landings'), `the Forecast clear hint "${hint}" must say it is backlog drain, not landings`);
  });
}

function smoothingChips(window, root) {
  const { SMOOTHING_OPTIONS } = window.DF_CHARTS;
  const groups = [...root.querySelectorAll('.chips')].filter(
    chips => JSON.stringify([...chips.querySelectorAll('button')].map(b => b.textContent)) === JSON.stringify([...SMOOTHING_OPTIONS]),
  );
  assert.equal(groups.length, 1, 'expected exactly one smoothing chip group offering SMOOTHING_OPTIONS');
  return groups[0];
}

function onChip(chips) {
  const on = [...chips.querySelectorAll('button.on')];
  assert.equal(on.length, 1, 'exactly one smoothing chip must be on');
  return on[0].textContent;
}

function chooseWindow(page, win) {
  const button = [...page.root.querySelectorAll('.toolbar .chips button')].find(chip => chip.textContent === win);
  assert.ok(button, `the toolbar offers no "${win}" window chip`);
  click(page.window, button);
}

test("app.jsx hands BurnTab the page's display window, which picks the default smoothing chip", t => {
  const page = openPage(t, window => seedDashboardData(window, burnSeed(window)));
  openTab(page, 'Burndown');
  const { defaultSmoothingForWindow } = page.window.DF_CHARTS;
  const { windowForTab, DEFAULT_WINDOW } = page.window.DF_WINDOW_CHIP;
  const pageWindow = windowForTab('burn', DEFAULT_WINDOW);
  const chosen = '90d';
  assert.notEqual(defaultSmoothingForWindow(pageWindow), defaultSmoothingForWindow(chosen), 'the two windows share a default smoothing');
  for (const win of [pageWindow, chosen]) {
    assert.notEqual(defaultSmoothingForWindow(win), defaultSmoothingForWindow(undefined), `${win} smooths like no window at all`);
  }

  assert.equal(onChip(smoothingChips(page.window, page.root)), defaultSmoothingForWindow(pageWindow));
  chooseWindow(page, chosen);
  assert.equal(onChip(smoothingChips(page.window, page.root)), defaultSmoothingForWindow(chosen));
  assert.deepEqual(page.consoleErrors, [], 'the page wrote to console.error');
});

test('tabs.jsx::BurnTab redraws the Net velocity spark at the smoothing chip the user picks', t => {
  const harness = openWindow(t);
  const container = mountBurnTab(harness);
  const { PALETTE, deriveVelocitySeries, defaultSmoothingForWindow, smoothingLabelToSeconds } = harness.window.DF_CHARTS;
  const b = harness.window.DF_DATA.BURNDOWN;
  const picked = '1h';
  assert.notEqual(picked, defaultSmoothingForWindow(BURN_PROPS.displayWindow), 'the picked chip is already the default');
  const sparkAt = secs => referenceMarks(harness, 'Sparkline', { values: deriveVelocitySeries(b.done, b.labels, secs), color: PALETTE.ok });
  const expected = sparkAt(smoothingLabelToSeconds(picked));
  assert.notDeepEqual(expected, sparkAt(smoothSecsFor(harness.window)), 'the fixture smooths alike at both chips');

  const chips = smoothingChips(harness.window, container);
  click(harness.window, [...chips.querySelectorAll('button')].find(button => button.textContent === picked));

  assert.equal(onChip(chips), picked);
  assert.deepEqual(pathMarks(tileSpark(container, 'Net velocity')), expected);
});

// ── Memoised charts ──
// BurnTab's status-mix charts and velocity sparks are memoised on the content
// they draw (value_memo.js). An equal-content poll (burnSeed rebuilt, so every
// payload is a fresh object, as data.js::applyKey lands each poll) must redraw
// none of them; any change they read must leave the tab exactly as a fresh
// mount draws it. Renders are recorded from load, since tabs.jsx destructures
// DF_CHARTS then. StatTile's own Sparkline is not counted: it reads the clock,
// so it redraws on every poll by design.

const BURN_RECORDED = ['StackedAreaChart', 'Sparkline'];

function openRecordingBurn(t) {
  const { seen, beforeScripts } = chartRecorder(BURN_RECORDED);
  const harness = openWindow(t, { beforeScripts });
  const instant = Date.parse('2026-10-14T10:05:00Z');
  harness.window.Date.now = () => instant;
  return { harness, seen };
}

// How many recorded Sparkline renders drew the project's done or pending
// velocity at `smoothSecs`.
function velocitySparkRenders(window, seen, smoothSecs) {
  const { deriveVelocitySeries } = window.DF_CHARTS;
  const pb = window.DF_BURNDOWN_BANDS.projectBurndownBlock(window.DF_DATA, P);
  const velocities = [pb.done, pb.pending].map(series => own(deriveVelocitySeries(series, pb.labels, smoothSecs)));
  return seen.Sparkline.filter(props => velocities.some(values => isDeepStrictEqual(own(props.values || []), values))).length;
}

for (const { view, show } of BURN_VIEWS) {
  test(`tabs.jsx::BurnTab ${view} view redraws no status mix and no velocity spark on an equal-content poll`, t => {
    const { harness, seen } = openRecordingBurn(t);
    const { window } = harness;
    seedDashboardData(window, burnSeed(window));
    const handle = harness.mount(window.DF_TABS.BurnTab, BURN_PROPS);
    show(window, handle.container);
    const smoothSecs = smoothSecsFor(window);
    const charts = seen.StackedAreaChart.length;
    const sparks = velocitySparkRenders(window, seen, smoothSecs);
    assert.ok(charts > 0 && sparks > 0, `precondition: the ${view} view draws a status mix and a velocity spark`);

    seedDashboardData(window, burnSeed(window));
    handle.rerender(BURN_PROPS);
    assert.equal(seen.StackedAreaChart.length, charts, 'an equal-content poll redrew a status mix');
    assert.equal(velocitySparkRenders(window, seen, smoothSecs), sparks, 'an equal-content poll redrew a velocity spark');
  });
}

const laterLastLabel = labels => [...labels.slice(0, -1), new Date(Date.parse(labels.at(-1)) + 30 * 60000).toISOString()];
const bumped = (values, at, by) => values.map((value, i) => (i === at ? value + by : value));

// Each case changes one input BurnTab's memoised charts read. `seed` rebuilds
// the poll; `chip` is the smoothing chip clicked; `props` are the props
// rerendered with; `clockMovesMs` moves the clock on after the poll lands (its
// receipt is stamped at the clock). The fresh mount gets the same view, chip,
// props and clock. The clock cases re-deliver the same content: every clock
// reader (StatTile, DatumReading, Pip) must move, and none may be frozen inside
// a memoised chart builder.
const BURN_STALENESS_CASES = [
  { input: 'an aggregate series value', view: 'aggregate', seed: { aggregate: b => ({ ...b, pending: bumped(b.pending, 1, 7) }) } },
  { input: 'a project series value', view: 'per-project', seed: { project: pb => ({ ...pb, done: bumped(pb.done, 1, 7) }) } },
  { input: 'a label', view: 'aggregate', seed: { aggregate: b => ({ ...b, labels: laterLastLabel(b.labels) }) } },
  { input: 'the smoothing chip', view: 'aggregate', chip: '1h' },
  { input: 'the display window', view: 'per-project', props: { ...BURN_PROPS, displayWindow: '7d' } },
  { input: 'nothing but the browser clock, hours on', view: 'aggregate', seed: {}, clockMovesMs: 3 * 3600000 },
  { input: 'nothing but the browser clock, hours on', view: 'per-project', seed: {}, clockMovesMs: 3 * 3600000 },
];

function pickChip(window, container, chip) {
  const chips = smoothingChips(window, container);
  click(window, [...chips.querySelectorAll('button')].find(button => button.textContent === chip));
}

for (const { input, view, seed, chip, props = BURN_PROPS, clockMovesMs = 0 } of BURN_STALENESS_CASES) {
  test(`tabs.jsx::BurnTab ${view} view, after a change to ${input}, draws exactly as a fresh mount`, t => {
    const { harness } = openRecordingBurn(t);
    const { window } = harness;
    const { show } = BURN_VIEWS.find(candidate => candidate.view === view);
    seedDashboardData(window, burnSeed(window));
    const handle = harness.mount(window.DF_TABS.BurnTab, BURN_PROPS);
    show(window, handle.container);
    const before = handle.container.innerHTML;

    if (seed) seedDashboardData(window, burnSeed(window, seed));
    if (clockMovesMs) {
      const later = window.Date.now() + clockMovesMs;
      window.Date.now = () => later;
    }
    handle.rerender(props);
    if (chip) pickChip(window, handle.container, chip);
    const after = handle.container.innerHTML;
    assert.notEqual(after, before, `changing ${input} changed nothing drawn`);

    const fresh = harness.mount(window.DF_TABS.BurnTab, props);
    show(window, fresh.container);
    if (chip) pickChip(window, fresh.container, chip);
    assert.equal(after, fresh.container.innerHTML, `the re-rendered tab is stale after a change to ${input}`);
  });
}

test('tabs.jsx refuses to load without window.DF_VALUE_MEMO', () => {
  assertRefusesToLoad('tabs.jsx', 'DF_VALUE_MEMO');
});

const CLOSED_PER_DAY_CAPTION = 'Closed / day (any path: gates, recon and bulk closes included)';

test("tabs.jsx::OrchTab Closed / day sparks the project's served completed_per_day", t => {
  const harness = openWindow(t);
  const { window } = harness;
  const vocab = window.DF_TASK_VOCAB;
  const task = taskRow({ project: P, agent: 'impl' });
  const completedPerDay = { labels: ['2026-10-12', '2026-10-13', '2026-10-14'], values: [2, 0, 5] };
  seedDashboardData(window, {
    ORCHESTRATORS: [orchestratorRow({ pid: 1, project: P, running: true })],
    PROJECTS: [projectRow(P)],
    TASKS_SNAPSHOT: { [P]: tasksSnapshotEntry([task], taskCensus({ [task.status]: 1 }, vocab)) },
    BURNDOWN: burndownBlock(vocab, AGGREGATE_SAMPLES, { ...VERDICT, projects: [] }),
    BURNDOWN_BY_PROJECT: {
      [P]: burndownProjectBlock(vocab, PROJECT_SAMPLES, AGGREGATE_SAMPLES, VERDICT, { completedPerDay }),
    },
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ORCHESTRATORS', 'TASKS_SNAPSHOT', 'BURNDOWN']),
  });
  const { container } = harness.mount(window.DF_TABS.OrchTab, { projectFilter: [], search: '' });

  assert.ok(!container.textContent.includes('Completed / day'), "OrchTab still captions its spark 'Completed / day'");
  const expected = referenceMarks(harness, 'Sparkline', { values: [2, 0, 5], color: window.DF_CHARTS.PALETTE.accent });
  assert.deepEqual(pathMarks(svgAfter(container, CLOSED_PER_DAY_CAPTION)), expected);
});

// ── Census tones ──
// task_vocab.js is generated from data/census.py, and
// tests/scripts/test_dashboard_task_vocab.py pins the two together, so
// window.DF_TASK_VOCAB.TONES is census.TONES. Each tone names a PALETTE key;
// a key PALETTE lacks reads undefined, which React renders as no colour.

test('every census tone names a top-level PALETTE colour', t => {
  const { window } = openWindow(t);
  const { MEMBERS, TONES } = window.DF_TASK_VOCAB;
  const { PALETTE } = window.DF_CHARTS;
  assert.deepEqual([...MEMBERS].filter(member => !(member in TONES)), [], 'every census member has a tone');

  const unresolved = Object.entries(TONES).filter(([, tone]) => typeof PALETTE[tone] !== 'string');
  const colourKeys = Object.keys(PALETTE).filter(key => typeof PALETTE[key] === 'string');
  assert.deepEqual(
    unresolved.map(([member, tone]) => `${member}: ${tone}`),
    [],
    `these census tones name no top-level PALETTE colour; the colour keys are ${colourKeys.join(', ')}`,
  );
});

test("tabs.jsx::BurnTab legend draws every census member in its tone's colour", t => {
  const harness = openWindow(t);
  const container = mountBurnTab(harness);
  const { window } = harness;
  const { MEMBERS, TONES } = window.DF_TASK_VOCAB;
  const { PALETTE } = window.DF_CHARTS;
  const legend = statusMixSvg(container).closest('.panel');

  const swatchOf = member => {
    const entries = [...legend.querySelectorAll('span')].filter(span => span.textContent === member && span.firstElementChild);
    assert.equal(entries.length, 1, `the legend has no single "${member}" entry`);
    return entries[0].firstElementChild.style.background;
  };
  assert.equal(swatchOf('infra-hold'), styledColor(window, PALETTE.stranded), "infra-hold's swatch is not PALETTE.stranded");
  for (const member of MEMBERS) {
    const swatch = swatchOf(member);
    assert.notEqual(swatch, '', `the ${member} swatch has no colour`);
    assert.equal(swatch, styledColor(window, PALETTE[TONES[member]]), `the ${member} swatch is not PALETTE.${TONES[member]}`);
  }
});

// ── Chart primitives keep a hole a hole ──
// Each component is mounted directly from window.DF_CHARTS, and its expected
// geometry is spark_path.js's own builder output (window.DF_SPARK_PATH) over
// the frame the component rendered: a missing sample draws nothing, a measured
// zero still draws, and no coordinate is NaN.

function mountChart(harness, name, props) {
  const component = harness.window.DF_CHARTS[name];
  assert.equal(typeof component, 'function', `DF_CHARTS exports no ${name}`);
  return harness.mount(component, props).container;
}

function strokePath(container) {
  const strokes = [...container.querySelectorAll('svg path[fill="none"]')];
  assert.equal(strokes.length, 1, `expected one stroke path, found ${strokes.length}`);
  return strokes[0].getAttribute('d');
}

const SPARKS = [
  { name: 'Sparkline', builder: 'sparkPaths' },
  { name: 'StepSpark', builder: 'stepPaths' },
];
const HOLED = [1, null, 3, 4];

for (const { name, builder } of SPARKS) {
  test(`charts.jsx::${name} draws ${builder}'s line, broken across a hole`, t => {
    const harness = openWindow(t);
    const { sparkPaths, stepPaths } = harness.window.DF_SPARK_PATH;
    assert.notEqual(sparkPaths(HOLED, 100, 28).line, stepPaths(HOLED, 100, 28).line, 'the two builders agree, so a crossed builder is invisible');

    const line = strokePath(mountChart(harness, name, { values: HOLED, width: 100, height: 28 }));
    assert.equal(line, harness.window.DF_SPARK_PATH[builder](HOLED, 100, 28).line);
    assert.equal(line.match(/M/g).length, 2, 'the line must be two subpaths across the hole');
  });

  for (const values of [[null, null, null], [undefined, NaN]]) {
    test(`charts.jsx::${name} draws nothing for an all-hole series [${values.map(String)}], not a floor line`, t => {
      const harness = openWindow(t);
      assert.equal(mountChart(harness, name, { values, width: 100, height: 28 }).querySelector('svg'), null);
    });
  }
}

const FIVE_LABELS = ['a', 'b', 'c', 'd', 'e'];

test("charts.jsx::LineChart draws axisPaths' line over its own frame, skipping holes, with no NaN", t => {
  const harness = openWindow(t);
  const values = [1, null, 3, undefined, 2];
  const container = mountChart(harness, 'LineChart', { series: [{ values }], labels: FIVE_LABELS });
  const { axisPaths, axisMax, plottableMax } = harness.window.DF_SPARK_PATH;

  assert.ok(pathData(container).every(d => !d.includes('NaN')), `a path carries NaN: ${pathData(container)}`);
  const frame = chartFrame(container.querySelector('svg'));
  const range = axisMax(plottableMax(values, 1), 4, false);
  const geom = { x0: frame.x0, y0: frame.top, width: frame.width, height: frame.floor - frame.top, count: FIVE_LABELS.length, min: 0, range };
  assert.equal(strokePath(container), axisPaths(values, geom).line);
  assert.equal(yTickLabels(container).at(-1), String(range));
});

test('charts.jsx::LineChart keeps its axes for an all-hole series and draws no series', t => {
  const harness = openWindow(t);
  const container = mountChart(harness, 'LineChart', { series: [{ values: FIVE_LABELS.map(() => null) }], labels: FIVE_LABELS });

  assert.equal(yTickLabels(container).length, 5);
  assert.equal(container.querySelectorAll('svg line').length, 5);
  assert.deepEqual(pathData(container), []);
});

test("charts.jsx::StackedAreaChart scales and draws stackedAreaPaths' bands, a hole carried as unknown", t => {
  const harness = openWindow(t);
  const stacks = [
    { key: 'a', color: 'red', values: [1, null, 2] },
    { key: 'b', color: 'blue', values: [1, 1, 1] },
  ];
  const container = mountChart(harness, 'StackedAreaChart', { stacks, labels: ['x', 'y', 'z'], formatY: String });
  const frame = chartFrame(container.querySelector('svg'));
  const geom = { x0: frame.x0, y0: frame.top, width: frame.width, height: frame.floor - frame.top, count: 3 };
  const built = harness.window.DF_SPARK_PATH.stackedAreaPaths(stacks, geom, max => max);

  assert.equal(yTickLabels(container).at(-1), String(built.max), 'the axis must top out at the measured totals');
  assert.deepEqual(pathData(container), [...built.paths].filter(Boolean));
  assert.ok(pathData(container).every(d => !d.includes('NaN')), `a band carries NaN: ${pathData(container)}`);
});

test('charts.jsx::BarChart draws no bar for a hole, keeps its label, and a zero-height bar for a measured zero', t => {
  const harness = openWindow(t);
  const container = mountChart(harness, 'BarChart', { values: [2, null, 0, 4], labels: ['a', 'b', 'c', 'd'] });

  const heights = [...container.querySelectorAll('svg rect')].map(rect => Number(rect.getAttribute('height')));
  assert.equal(heights.length, 3, 'one rect per measured slot');
  assert.ok(heights.every(Number.isFinite), `a bar height is not finite: ${heights}`);
  assert.equal(heights[1], 0, 'the measured zero draws a zero-height bar');
  const categories = [...container.querySelectorAll('svg text[text-anchor="middle"]')].map(text => text.textContent);
  assert.deepEqual(categories, ['a', 'b', 'c', 'd'], 'the hole keeps its category label');
});

test('charts.jsx::HistBar draws nothing for a hole and a floored empty bar for a measured zero', t => {
  const harness = openWindow(t);
  const values = [2, null, 0];
  const container = mountChart(harness, 'HistBar', { values });
  const { barFractions, plottableMax } = harness.window.DF_SPARK_PATH;
  const [measured, hole, zero] = container.firstElementChild.children;

  assert.equal(hole.style.height, '');
  assert.equal(hole.style.background, '');
  assert.equal(zero.style.height, '0%');
  assert.equal(zero.style.minHeight, '1px');
  assert.equal(measured.style.height, `${barFractions(values, plottableMax(values, 1)).fractions[0] * 100}%`);
});

const DOLLARS = v => `$${v.toFixed(2)}`;

function hbarRows(container) {
  return [...container.firstElementChild.children].map(row => ({
    value: row.querySelector('.mono').textContent,
    bars: row.lastElementChild.children,
  }));
}

test('charts.jsx::HBarChart renders a row with no value as an em dash and no bar, never calling formatVal on it', t => {
  const harness = openWindow(t);
  const container = mountChart(harness, 'HBarChart', { rows: [{ label: 'a', total: 2 }, { label: 'b' }], formatVal: DOLLARS });

  const [a, b] = hbarRows(container);
  assert.equal(a.value, '$2.00');
  assert.equal(b.value, '—');
  assert.equal(b.bars.length, 0, 'the row with no value draws no fill');
});

test('charts.jsx::HBarChart draws no segment for a key the row lacks, titling the rest through formatVal', t => {
  const harness = openWindow(t);
  const segments = [{ key: 'x', color: 'red', label: 'X' }, { key: 'y', color: 'blue', label: 'Y' }];
  const rows = [{ label: 'a', total: 3, x: 1, y: 2 }, { label: 'b', total: 1, x: 1 }];
  const container = mountChart(harness, 'HBarChart', { rows, segments, formatVal: DOLLARS });

  const [, b] = hbarRows(container);
  assert.equal(b.bars.length, 1, 'the row lacking y draws exactly one segment');
  assert.equal(b.bars[0].title, `X: ${DOLLARS(1)}`);
});

test('charts.jsx refuses to load without window.DF_SPARK_PATH', () => {
  assertRefusesToLoad('charts.jsx', 'DF_SPARK_PATH');
});

// ── Axis labels and count axes ──
// formatY only presents the raw tick it is handed. A COUNT axis snaps its
// maximum up to a whole multiple of the tick count (spark_path.js::axisMax);
// a fraction axis keeps its exact data maximum, or a 0..1 axis would read
// 0..400%. Each site below is found in its rendered tab and its geometry read
// back, so what is pinned is what the countAxis flag DOES there, whatever
// formatter the site passes.

function peakY(svg) {
  const ys = [...svg.querySelectorAll('path')].flatMap(path =>
    [...path.getAttribute('d').matchAll(/[ML]\s*[-\d.e]+,([-\d.e]+)/g)].map(match => Number(match[1])),
  );
  assert.ok(ys.length > 0, 'the chart drew no data to find a peak in');
  return Math.min(...ys);
}

function chartAfter(container, prefix) {
  return svgAfter(container, prefix, { withTicks: true });
}

function tickValues(max, ticks) {
  return Array.from({ length: ticks + 1 }, (_, i) => (max * i) / ticks);
}

for (const [peak, labels] of [[7, ['0', '2', '4', '5', '7']], [10, ['0', '3', '5', '8', '10']]]) {
  test(`charts.jsx::StackedAreaChart's default formatY rounds the raw ticks of an axis peaking at ${peak}`, t => {
    const harness = openWindow(t);
    const container = mountChart(harness, 'StackedAreaChart', { stacks: [{ key: 'a', color: 'red', values: [3, peak] }], labels: ['x', 'y'] });
    assert.deepEqual(yTickLabels(container), labels);
  });
}

test('charts.jsx::LineChart hands a caller formatY the raw tick', t => {
  const harness = openWindow(t);
  const handed = [];
  const formatY = tick => {
    handed.push(tick);
    return String(tick);
  };
  mountChart(harness, 'LineChart', { series: [{ values: [0, 7] }], labels: ['x', 'y'], formatY });
  assert.deepEqual(handed, [0, 1.75, 3.5, 5.25, 7]);
});

const D28 = '2026-09-20';
const D7 = '2026-10-10';
const ESC_PER_DONE_PEAK = 1.4;

// One project's Origin, Lifespan and Workflow panels, at the 'all' window:
// a two-day Origin stack totalling 2 then 7, two tiers' resolution samples,
// tier absorption over two weeks, churn peaking at 7 and an esc-per-done
// ratio peaking at 1.4, above LineChart's minAxisMax seed of 1.
function mountEscalationAnalytics(harness) {
  const { window } = harness;
  window.localStorage.setItem('df.escanalytics.window', JSON.stringify('all'));
  const workflow = {
    tier_weekly: { '2026-W40': { steward: 2 }, '2026-W41': { steward: 3, cascade: 1 } },
    churn_daily: { [D28]: 2, [D7]: 7 },
    esc_per_done_daily: [
      { date: D28, filings: 7, done: 5, ratio: ESC_PER_DONE_PEAK },
      { date: D7, filings: 7, done: 10, ratio: 0.7 },
    ],
    done_counts_read: true,
    flow_daily: [],
  };
  seedDashboardData(window, {
    ESCALATION_ANALYTICS: escalationAnalytics([{
      project: P,
      origin: { daily_by_source: { [D28]: { a: 2 }, [D7]: { a: 3, b: 4 } }, sources: [] },
      samples: [[D7, 'steward', 1, 600], [D7, 'cascade', 1, 3600]],
      lifespan: { percentiles_by_level: { 1: { p50: 600, p90: 3600 } } },
      workflow,
    }]),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ESCALATION_ANALYTICS']),
  });
  return harness.mount(window.DF_TABS.EscalationAnalyticsTab, { projectFilter: [] }).container;
}

test("tab_escalation_analytics.jsx::WorkflowPanel's 100% stack reads 0% to 100% in quarters", t => {
  const harness = openWindow(t);
  const container = mountEscalationAnalytics(harness);
  assert.deepEqual(yTickLabels(chartAfter(container, 'Workflow — resolver mix')), ['0%', '25%', '50%', '75%', '100%']);
});

test("tab_escalation_analytics.jsx::WorkflowPanel's esc-per-done ratio keeps its exact fractional ticks", t => {
  const harness = openWindow(t);
  const container = mountEscalationAnalytics(harness);
  const { axisMax } = harness.window.DF_SPARK_PATH;
  assert.deepEqual(
    yTickLabels(chartAfter(container, 'Escalations filed per task done')),
    tickValues(axisMax(ESC_PER_DONE_PEAK, 4, false), 4).map(String),
  );
});

const MEMORY_OPS_PEAKING_AT_7 = () => memoryOps({ labels: ['07:00', '08:00', '09:00'], reads: [3, 7, 2], writes: [1, 2, 1], other: [0, 0, 0] });

function mountWithMemoryOps(harness, component, props) {
  const { window } = harness;
  seedDashboardData(window, {
    MEMORY_OPS: MEMORY_OPS_PEAKING_AT_7(),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['MEMORY_OPS']),
  });
  return harness.mount(component(window), props).container;
}

// The largest column total of a burndown block's bands.
function burnPeak(window, block) {
  const stacks = window.DF_BURNDOWN_BANDS.burndownStacks(block, window.DF_CHARTS.PALETTE);
  return Math.max(...block.labels.map((_, i) => stacks.reduce((sum, stack) => sum + stack.values[i], 0)));
}

// Each count site: the chart it draws, and the data maximum M it plots.
const COUNT_SITES = [
  {
    site: "tabs.jsx::MemoryTab 'Reads vs writes'",
    locate(harness) {
      const container = mountWithMemoryOps(harness, window => window.DF_TABS.MemoryTab, { projectFilter: [], onNavigate: () => {} });
      return { svg: panelTitled(container, 'Reads vs writes').querySelector('svg'), max: 7 };
    },
  },
  {
    site: "tab_overview.jsx::OverviewTab 'Activity timeline'",
    locate(harness) {
      const container = mountWithMemoryOps(harness, window => window.DF_OVERVIEW.OverviewTab, { paused: false });
      return { svg: panelTitled(container, 'Activity timeline').querySelector('svg'), max: 7 };
    },
  },
  {
    site: 'tab_escalation_analytics.jsx::WorkflowPanel churn',
    locate: harness => ({ svg: chartAfter(mountEscalationAnalytics(harness), 'Churn — same-task re-filings within 24h'), max: 7 }),
  },
  {
    site: 'tab_escalation_analytics.jsx::OriginPanel',
    locate: harness => ({ svg: chartAfter(mountEscalationAnalytics(harness), 'Origin — filings by source'), max: 7 }),
  },
  {
    site: 'tabs.jsx::BurnTab aggregate Status mix',
    locate(harness) {
      const svg = statusMixSvg(mountBurnTab(harness));
      return { svg, max: burnPeak(harness.window, harness.window.DF_DATA.BURNDOWN) };
    },
  },
  {
    site: 'tabs.jsx::BurnTab per-project Status mix',
    locate(harness) {
      const container = mountBurnTab(harness);
      showPerProject(harness.window, container);
      const own = { ...harness.window.DF_DATA.BURNDOWN_BY_PROJECT[P], labels: ownLabels(harness.window) };
      return { svg: statusMixSvg(container), max: burnPeak(harness.window, own) };
    },
  },
];

for (const { site, locate } of COUNT_SITES) {
  test(`${site} is a count axis: its data peak sits on axisMax's snapped scale`, t => {
    const harness = openWindow(t);
    const { svg, max } = locate(harness);
    const snapped = harness.window.DF_SPARK_PATH.axisMax(max, 4, true);
    assert.notEqual(snapped, max, `the fixture's maximum ${max} does not make the snap visible`);

    const { floor, top } = chartFrame(svg);
    const height = (floor - peakY(svg)) / (floor - top);
    assert.ok(Math.abs(height - max / snapped) < 1e-9, `the peak stands ${height} of the axis high; a count axis puts it at ${max}/${snapped}`);
  });
}

// Each fraction site: the chart it draws, and its data maximum.
const FRACTION_SITES = [
  {
    site: 'tab_escalation_analytics.jsx::WorkflowPanel esc-per-done ratio',
    locate: harness => ({ svg: chartAfter(mountEscalationAnalytics(harness), 'Escalations filed per task done'), max: ESC_PER_DONE_PEAK }),
  },
  {
    site: 'tab_escalation_analytics.jsx::WorkflowPanel 100% stack',
    locate: harness => ({ svg: chartAfter(mountEscalationAnalytics(harness), 'Workflow — resolver mix'), max: 1 }),
  },
  {
    site: 'tab_escalation_analytics.jsx::LifespanPanel ECDF',
    locate: harness => ({ svg: chartAfter(mountEscalationAnalytics(harness), 'Resolution-time ECDF by resolver tier'), max: 1 }),
  },
  {
    site: 'tabs.jsx::MergeTab Throughput landings/day',
    locate(harness) {
      const { window } = harness;
      seedDashboardData(window, {
        MERGE_QUEUE: { [P]: mergeQueueBlock({ bucketMinutes: 60, rates: [1, 5, 2] }) },
        __receipt: receiptsFor(window.DF_DATA_LOADER, ['MERGE_QUEUE']),
      });
      const { container } = harness.mount(window.DF_TABS.MergeTab, { projectFilter: [] });
      return { svg: panelTitled(container, 'Throughput').querySelector('svg'), max: 5 };
    },
  },
];

for (const { site, locate } of FRACTION_SITES) {
  test(`${site} keeps its exact data maximum: its peak reaches the top gridline`, t => {
    const harness = openWindow(t);
    const { svg, max } = locate(harness);
    assert.notEqual(harness.window.DF_SPARK_PATH.axisMax(max, 4, true), max, `a snap of ${max} would be invisible`);

    const { top } = chartFrame(svg);
    const peak = peakY(svg);
    assert.ok(Math.abs(peak - top) < 1e-9, `the peak sits at y=${peak}, below the top gridline at y=${top}`);
  });
}
