// The Memory tab (tabs.jsx::MemoryTab) and the memory-eval section it hosts
// (tab_memory_evals.jsx::MemoryEvalsSection), rendered in a jsdom window
// (dom_harness.mjs): the tab's stat tiles, donut and panels, and the
// section's cards, metric rows, verdict badges, trend cells, escalation links,
// storm banner, unmatched panel and limits provenance, down to the page wiring
// that reaches the tab from the rail. Nothing is read from script text. Every
// expected value is taken from the shipped helpers' public globals
// (DF_MEMORY_READINGS, DF_MEMORY_EVALS_FMT, DF_DATUM, DF_SPARK_PATH, and the
// DF_CHARTS primitives mounted directly for a chart's drawing) over the seeded
// DF_DATA. A literal is written out only where it is itself the behaviour
// under test (a data-testid, the tab's own wording, a reason from the
// producer's vocabulary).
//
// This file replaced the source-text modules test_tab_memory.py and
// test_tab_memory_evals.py. Behaviours rendered elsewhere are not repeated
// here: the plan route and the Write queue hint naming a failed path
// (jsx_render_memory.test.mjs); the referent panel's served columns, rows and
// filtered head (jsx_render_memory_referent.test.mjs); the provenance
// disclosure's persistence policy (render_persisted_state_consumers.test.mjs);
// every pure helper of memory_evals_fmt.js and its badge matrix
// (memory_evals_fmt.test.mjs). The client's vocabulary against the producer's
// (memory_evals.py::PARITY_STATES, ::_KNOWN_VERDICTS) cannot be seen from a
// window and is test_memory_evals_client_contract.py's.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import {
  assertRefusesToLoad,
  click,
  oneByTestId,
  openWindow,
  own,
  panelTitled,
  spansDescribedBy,
  sparkLine,
  statTile,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  MEMORY_EVAL_RUN_STAMPS,
  memoryEvalCard,
  memoryEvalEscalation,
  memoryEvalIssue,
  memoryEvalMetric,
  memoryEvalVerdict,
  memoryEvalsPayload,
  memoryOps,
  memoryStatus,
  receiptsFor,
  servingEndpoint,
  wireDatum,
  writeQueueValue,
} from './wire_fixtures.mjs';

// Assertions compare text, counts and booleans, never a DOM element: a failing
// assert.equal on a jsdom element inspects the whole window to print its diff.

function view(window, datum, format) {
  return window.DF_DATUM.datumView(datum, { now: Date.now(), format });
}

// The tab's count formatter: a grouped count, so 1234 reads 1,234.
const COUNT = n => n.toLocaleString();

function metaOf(panel) {
  return panel.querySelector('.panel-head > .meta');
}

// ── MemoryTab (tabs.jsx::MemoryTab) ───────────────────────────────────────

// A reachable queue holding enough pending writes that the count formatter
// groups them, with parked rows and an oldest pending age, so its hint has
// every part.
function busyQueue() {
  return wireDatum(writeQueueValue({ pending: 1234, retry: 1, parked: 2, oldestPendingAgeSeconds: 90 }));
}

// An hourly window whose newest hour (120 ops) is neither its first hour (60)
// nor its sum (190), and whose by_operation slices sum to 1,900, not to the
// served totals.total of 190: a tile, caption or donut reading the wrong part
// of the payload, or re-counting the slices, cannot match.
function measuredOps() {
  return memoryOps({
    labels: ['07:00', '08:00', '09:00'], reads: [30, 0, 90], writes: [20, 10, 20], other: [10, 0, 10],
    byOperation: [['search', 1200], ['add_memory', 700]],
  });
}

// A referent window whose one project serves fractions (37%, 12%) that are no
// ratio of its own counts, so a cell dividing the counts itself cannot match.
const REFERENT_WINDOW = Object.freeze({
  since: '2026-10-07T10:00:00+00:00',
  until: '2026-10-14T10:00:00+00:00',
  unit: 'writes',
  sources: ['declared', 'metadata', 'derived', 'none'],
  projects: [
    {
      project_id: 'dark_factory',
      writes: { declared: 1, metadata: 1, derived: 1, none: 1 },
      unrecorded: 1, recorded: 4, undeclared_fraction: 0.37, none_fraction: 0.12,
    },
  ],
});

// MemoryTab's data as the polls would land it; each named part replaces its
// default.
function seedMemoryTab(window, { status, ops, referents } = {}) {
  const patch = {
    MEMORY_STATUS: status ?? memoryStatus({ queue: busyQueue() }),
    MEMORY_OPS: ops ?? measuredOps(),
    REFERENT_SOURCE_COUNTS: wireDatum(referents ?? REFERENT_WINDOW),
  };
  seedDashboardData(window, { ...patch, __receipt: receiptsFor(window.DF_DATA_LOADER, Object.keys(patch)) });
}

function mountMemoryTab(t, arm) {
  const harness = openWindow(t);
  seedMemoryTab(harness.window, arm);
  const { container } = harness.mount(harness.window.DF_TABS.MemoryTab, { projectFilter: [], onNavigate: () => {} });
  return { window: harness.window, container };
}

test('tabs.jsx refuses to load without DF_MEMORY_READINGS: the Memory tab reads its readers with no fallback', () => {
  assertRefusesToLoad('tabs.jsx', 'DF_MEMORY_READINGS');
});

test("the 'Write queue' tile reads its count and its hint from one writeQueue Datum", t => {
  const { window, container } = mountMemoryTab(t);
  const { writeQueue, queueHint } = window.DF_MEMORY_READINGS;
  const queue = writeQueue(window.DF_DATA);
  const reading = view(window, queue, q => COUNT(q.pending));
  const hint = queueHint(queue);
  assert.notEqual(reading.text, String(queue.value.pending), 'precondition: the count formatter groups the digits');
  assert.ok(hint, 'precondition: a reachable queue has a hint');

  const tile = statTile(container, 'Write queue');

  const value = tile.querySelector('.val').textContent;
  assert.ok(value.startsWith(reading.text), `the tile reads ${value}, not ${reading.text}`);
  assert.equal(tile.querySelector('.lbl').textContent, `Write queue · ${hint}`);
});

test("an unknown queue reads the 'Write queue' tile as the hole, titled with its reason, with no hint", t => {
  const reason = 'the write queue could not be reached';
  const unknown = wireDatum(null, { as_of: null, state: 'unknown', reason });
  const { window, container } = mountMemoryTab(t, { status: memoryStatus({ queue: unknown }) });
  const { writeQueue, queueHint } = window.DF_MEMORY_READINGS;
  const queue = writeQueue(window.DF_DATA);
  const reading = view(window, queue, q => COUNT(q.pending));
  assert.ok(reading.isHole, 'precondition: the unknown queue reaches the tab as a hole');
  assert.equal(queueHint(queue), null, 'precondition: a hole has no hint');

  const tile = statTile(container, 'Write queue');

  const value = tile.querySelector('.val');
  assert.ok(value.textContent.startsWith(reading.text), value.textContent);
  assert.equal(value.getAttribute('title'), reason);
  assert.equal(tile.querySelector('.lbl').textContent, 'Write queue');
});

test("the 'Ops / hr' tile reads the newest served hour, over the served hourly totals", t => {
  const { window, container } = mountMemoryTab(t);
  const D = window.DF_DATA;
  const reading = view(window, window.DF_MEMORY_READINGS.newestHourOps(D), COUNT);
  const hours = D.MEMORY_OPS.total;
  assert.notEqual(reading.text, COUNT(hours[0]), 'precondition: the newest hour is not the first');
  assert.notEqual(reading.text, COUNT(hours.reduce((n, x) => n + x, 0)), 'precondition: the newest hour is not the sum');

  const tile = statTile(container, 'Ops / hr');

  assert.ok(tile.querySelector('.val').textContent.startsWith(reading.text), tile.querySelector('.val').textContent);
  assert.equal(sparkLine(tile), window.DF_SPARK_PATH.sparkPaths(hours, 100, 28).line);
});

test("the Operations donut's centre reads the served total, not a re-count of its slices", t => {
  const { window, container } = mountMemoryTab(t);
  const D = window.DF_DATA;
  const expected = window.DF_MEMORY_READINGS.opsTotalText(D);
  const slices = COUNT(D.MEMORY_OPS.by_operation.reduce((n, slice) => n + slice.value, 0));
  assert.notEqual(expected, slices, 'precondition: the slices do not sum to the served total');

  const texts = [...panelTitled(container, 'Operations · 24h').querySelectorAll('svg text')].map(text => text.textContent);

  assert.deepEqual(texts, [expected, 'ops']);
});

for (const { arm, ops } of [
  { arm: 'measured', ops: measuredOps },
  { arm: 'unmeasured', ops: () => memoryOps({ unmeasured: 'the write journal could not be read' }) },
]) {
  test(`the 'Reads vs writes' panel's meta states the window's served totals (${arm})`, t => {
    const { window, container } = mountMemoryTab(t, { ops: ops() });
    const { opsTotals, opsCaption } = window.DF_MEMORY_READINGS;
    const reading = view(window, opsTotals(window.DF_DATA), opsCaption);
    assert.equal(reading.isHole, arm === 'unmeasured', `precondition: the ${arm} window reaches the tab as such`);

    const meta = metaOf(panelTitled(container, 'Reads vs writes · last 24h'));

    assert.equal(meta.textContent, reading.text);
    assert.equal(meta.querySelector('span').getAttribute('title'), reading.title || null);
  });
}

test("the referent panel's undeclared and none % cells read the served fractions, never a ratio of the counts", t => {
  const { window, container } = mountMemoryTab(t);
  const { referentSourceCounts, referentSourceRows } = window.DF_MEMORY_READINGS;
  const [expected] = referentSourceRows(referentSourceCounts(window.DF_DATA), []);
  const served = REFERENT_WINDOW.projects[0];
  const counts = [...Object.values(served.writes), served.unrecorded, served.recorded];
  const ratios = new Set(counts.flatMap(a => counts.filter(b => b > 0).map(b => `${Math.round((a / b) * 100)}%`)));
  for (const text of [expected.undeclared_text, expected.none_text]) {
    assert.ok(!ratios.has(text), `precondition: ${text} is no ratio of the row's own counts`);
  }

  const panel = panelTitled(container, 'Referent declarations · last 7d');
  const row = [...panel.querySelectorAll('tbody tr')].find(tr => tr.firstChild.textContent === served.project_id);
  const cells = [...row.children].map(td => td.textContent);

  assert.deepEqual(cells.slice(-2), [expected.undeclared_text, expected.none_text]);
});


// ── The memory-eval section (tab_memory_evals.jsx::MemoryEvalsSection) ──

const MEMORY_EVAL_ID = 'e1-retrieval-health';
const TRIPWIRE = 'topic-canonical-present';

// The section mounted over `payload`, with every onNavigate call recorded.
// `options` pass through to openWindow (a beforeScripts hook); `props`, when
// given, replace the recording onNavigate. `handle` is the mount's, for a
// rerender; `harness` mounts more beside it in the same window.
function mountMemoryEvals(t, payload, { options, props } = {}) {
  const harness = openWindow(t, options);
  const { window } = harness;
  seedDashboardData(window, {
    MEMORY_EVALS: payload,
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['MEMORY_EVALS']),
  });
  const navigations = [];
  const handle = harness.mount(window.DF_MEMORY_EVALS.MemoryEvalsSection, props ?? {
    onNavigate: (...args) => navigations.push(args),
  });
  return { window, container: handle.container, navigations, harness, handle };
}

const STORM_NOTE = 'link suppressed — storm aggregate';

const ownVerdicts = metric => metric.verdicts.filter(verdict => verdict.item == null);
const itemVerdicts = metric => metric.verdicts.filter(verdict => verdict.item != null);

// The rendered table rows in payload order: per metric, one row holding the
// verdicts that judge the metric as a whole, then one row per item verdict.
function metricRowElements(container, metrics) {
  const trs = [...container.querySelectorAll('tbody tr')];
  const expected = metrics.flatMap(metric => [
    { metric, item: null, verdicts: ownVerdicts(metric) },
    ...itemVerdicts(metric).map(verdict => ({ metric, item: verdict.item, verdicts: [verdict] })),
  ]);
  assert.equal(trs.length, expected.length, 'each metric must render one row plus one row per item verdict');
  return expected.map((row, i) => ({ ...row, tr: trs[i] }));
}

function escalationLinks(root) {
  return [...root.querySelectorAll('[data-testid="memory-eval-escalation-link"]')];
}

function occurrences(text, needle) {
  return text.split(needle).length - 1;
}

// The one span in `tr` that renders verdictBadge(verdict): its words, its
// classes, and the evaluator's verdict_detail as its title.
function renderedBadge(window, tr, verdict) {
  const badge = window.DF_MEMORY_EVALS_FMT.verdictBadge(verdict);
  const spans = spansDescribedBy(tr, { ...badge, title: verdict.verdict_detail || '' });
  assert.equal(spans.length, 1, `${verdict.item ?? 'item-less'}: expected one span reading "${badge.label}"`);
  return spans[0];
}

// What every rendered row must show of its own verdicts, and nothing more: each
// verdict's badge, a link only for a linked verdict, the storm note only on a
// storm_collapsed one, the fingerprint only where the entry carries one, and a
// trend chart in the metric's own row alone.
function assertRendersItsVerdicts(window, row) {
  const { metric, item, verdicts, tr } = row;
  const where = `${metric.metric_id} ${item ?? '(metric row)'}`;
  for (const verdict of verdicts) renderedBadge(window, tr, verdict);

  const linked = verdicts.filter(verdict => verdict.escalation);
  const links = escalationLinks(tr);
  assert.equal(links.length, linked.length, `${where} renders ${links.length} escalation links`);
  linked.forEach((verdict, i) => assert.ok(links[i].textContent.includes(verdict.escalation.id), links[i].textContent));

  assert.equal(
    occurrences(tr.textContent, STORM_NOTE),
    verdicts.filter(verdict => verdict.parity === 'storm_collapsed').length,
    `${where}: the storm-suppression note and the storm_collapsed verdicts disagree`,
  );

  for (const verdict of verdicts) {
    if (verdict.fingerprint) assert.ok(tr.textContent.includes(`fp ${verdict.fingerprint}`), `${where}: no fp line`);
  }
  if (verdicts.every(verdict => !verdict.fingerprint)) {
    assert.ok(!tr.textContent.includes('fp '), `${where} renders an fp line for no fingerprint: ${tr.textContent}`);
  }

  const charts = tr.querySelectorAll('[data-testid="memory-eval-trend-chart"]').length;
  assert.equal(charts, item === null ? 1 : 0, `${where} renders ${charts} trend charts`);
}

// Each item row names its own item and no other; the metric's own row names none.
function assertItemsNamed(rows) {
  const items = rows.map(row => row.item).filter(item => item !== null);
  for (const row of rows) {
    const firstCell = row.tr.querySelector('td').textContent;
    if (row.item === null) assert.ok(firstCell.includes(row.metric.metric_id), firstCell);
    else assert.ok(firstCell.includes(`item ${row.item}`), `the item is not named in its row: ${firstCell}`);
    for (const other of items) {
      assert.equal(row.tr.textContent.includes(other), other === row.item, `the ${row.item ?? 'metric'} row and ${other} disagree`);
    }
  }
}

test("tab_memory_evals.jsx::MemoryEvalsSection renders each parity state in verdictBadge's words and links only open escalations", t => {
  const alarmed = memoryEvalEscalation('esc-alarmed');
  const recovered = memoryEvalEscalation('esc-recovered');
  const metrics = [
    memoryEvalMetric({
      limit_ref: 'alpha=0.002777777777777778',
      verdicts: [memoryEvalVerdict({
        verdict: 'alarm', verdict_detail: '12/30 against a pooled baseline of 72/90 over 3 run(s).',
        fingerprint: alarmed.dedupe_fingerprint, escalation: alarmed, parity: 'alarmed_open',
      })],
    }),
    memoryEvalMetric({
      metric_id: 'dangling-pointers', kind: 'count', rule_kind: 'count',
      verdicts: [memoryEvalVerdict({
        verdict: 'no_alarm', fingerprint: recovered.dedupe_fingerprint, escalation: recovered, parity: 'recovered_open',
      })],
    }),
    memoryEvalMetric({
      metric_id: 'superseded-above-successor', kind: 'count', rule_kind: 'count',
      verdicts: [memoryEvalVerdict({ verdict: 'insufficient_data', fingerprint: 'fp-insufficient', parity: 'insufficient_data' })],
    }),
    memoryEvalMetric({
      metric_id: TRIPWIRE, kind: 'tripwire', rule_kind: 'tripwire',
      verdicts: [{ item: 't-recon-watcher-triage', verdict: 'grandfathered', parity: 'grandfathered', escalation: null }],
    }),
  ];
  const payload = memoryEvalsPayload({ evals: [memoryEvalCard(MEMORY_EVAL_ID, metrics)] });
  const { window, container, navigations } = mountMemoryEvals(t, payload);

  const rows = metricRowElements(container, metrics);
  for (const row of rows) {
    assertRendersItsVerdicts(window, row);
    for (const verdict of row.verdicts) {
      const badge = renderedBadge(window, row.tr, verdict);
      if (!verdict.escalation) assert.ok(!badge.classList.contains('bad'), `${verdict.parity} renders alarm-shaped: ${badge.className}`);
    }
  }
  assert.equal(occurrences(container.textContent, metrics[0].limit_ref), 1, 'limit_ref renders once, on its metric row');
  assert.ok(rows[0].tr.textContent.includes(metrics[0].limit_ref));

  click(window, escalationLinks(rows[0].tr)[0]);
  assert.equal(navigations.length, 1);
  const [view, target] = navigations[0];
  assert.equal(view, 'esc');
  assert.deepEqual({ ...target }, { queue: payload.escalation_queue, id: alarmed.id });
});

test('tab_memory_evals.jsx::MemoryEvalsSection under a storm renders one aggregate banner and no per-metric links', t => {
  const aggregate = memoryEvalEscalation('esc-storm-aggregate');
  const storm = {
    triggered: true, alarm_count: 3, aggregate_fingerprint: aggregate.dedupe_fingerprint, escalation: aggregate,
  };
  const collapsed = ['canonical-in-top-5', 'dangling-pointers'].map(metricId =>
    memoryEvalMetric({
      metric_id: metricId,
      verdicts: [memoryEvalVerdict({ verdict: 'alarm', fingerprint: `fp-${metricId}`, parity: 'storm_collapsed' })],
    }),
  );
  const tripwire = memoryEvalMetric({
    metric_id: TRIPWIRE, kind: 'tripwire', rule_kind: 'tripwire',
    verdicts: [
      memoryEvalVerdict({ item: 't-alpha', verdict: 'alarm', fingerprint: 'fp-t-alpha', parity: 'storm_collapsed' }),
      { item: 't-recon-watcher-triage', verdict: 'grandfathered', parity: 'grandfathered', escalation: null },
    ],
  });
  const metrics = [...collapsed, tripwire];
  const payload = memoryEvalsPayload({ evals: [memoryEvalCard(MEMORY_EVAL_ID, metrics)], storm_escape: storm });
  const { window, container } = mountMemoryEvals(t, payload);

  const banner = oneByTestId(container, 'memory-eval-storm-banner');
  assert.ok(banner.textContent.includes(`${storm.alarm_count} alarms`), banner.textContent);
  const bannerLinks = escalationLinks(banner);
  assert.equal(bannerLinks.length, 1, 'the banner must link the aggregate escalation');
  assert.ok(bannerLinks[0].textContent.includes(aggregate.id), bannerLinks[0].textContent);

  for (const row of metricRowElements(container, metrics)) assertRendersItsVerdicts(window, row);
  assert.equal(occurrences(container.textContent, STORM_NOTE), 3, 'one storm note per storm_collapsed verdict');
  assert.equal(escalationLinks(container).length, 1, 'only the banner may link an escalation under a storm');
});

test("tab_memory_evals.jsx::MemoryEvalsSection renders a tripwire's item verdicts as one row per item under its metric", t => {
  const alarmed = memoryEvalEscalation('esc-item-1');
  const limitRef = `grandfather_set_hash=${'f8c4'.repeat(16)}`;
  const metrics = [
    memoryEvalMetric({
      limit_ref: 'alpha=0.002777777777777778',
      verdicts: [memoryEvalVerdict({
        verdict: 'no_alarm', verdict_detail: '12/30 against a pooled baseline.', fingerprint: 'fp-window', parity: 'clear',
      })],
    }),
    memoryEvalMetric({
      metric_id: TRIPWIRE, kind: 'tripwire', rule_kind: 'tripwire', value: 1, limit_ref: limitRef,
      trend: { values: [1, 1] },
      verdicts: [
        memoryEvalVerdict({
          item: 't-alpha', verdict: 'alarm', verdict_detail: "Item 't-alpha' newly fails and is not grandfathered.",
          fingerprint: alarmed.dedupe_fingerprint, escalation: alarmed, parity: 'alarmed_open',
        }),
        { item: 't-beta', verdict: 'grandfathered', parity: 'grandfathered', escalation: null },
      ],
    }),
  ];
  const payload = memoryEvalsPayload({ evals: [memoryEvalCard(MEMORY_EVAL_ID, metrics)] });
  const { window, container } = mountMemoryEvals(t, payload);

  const rows = metricRowElements(container, metrics);
  assert.deepEqual(rows.map(row => [row.metric.metric_id, row.item]), [
    ['canonical-in-top-5', null], [TRIPWIRE, null], [TRIPWIRE, 't-alpha'], [TRIPWIRE, 't-beta'],
  ]);
  for (const row of rows) assertRendersItsVerdicts(window, row);
  assertItemsNamed(rows.filter(row => row.metric.metric_id === TRIPWIRE));
  assert.equal(occurrences(container.textContent, limitRef), 1, "the tripwire's limit_ref renders once");
  assert.ok(rows[1].tr.textContent.includes(limitRef), 'limit_ref renders on the metric row, not an item row');
});

const THREE_RUN_STAMPS = ['20260701T031500Z', '20260702T031500Z', '20260703T031500Z'];

// The one metric row of a card over THREE_RUN_STAMPS whose metric carries `values`.
function mountMetricOverThreeRuns(t, values) {
  const metrics = [memoryEvalMetric({ trend: { values } })];
  const payload = memoryEvalsPayload({ evals: [memoryEvalCard(MEMORY_EVAL_ID, metrics, THREE_RUN_STAMPS)] });
  const { container } = mountMemoryEvals(t, payload);
  return metricRowElements(container, metrics)[0].tr;
}

test("tab_memory_evals.jsx::MemoryEvalMetricRow draws a metric's trend over its eval card's run_stamps", t => {
  const tr = mountMetricOverThreeRuns(t, [0.9, 0.8, 0.9]);
  const chart = oneByTestId(tr, 'memory-eval-trend-chart');
  assert.equal(chart.title, `${THREE_RUN_STAMPS[0]} → ${THREE_RUN_STAMPS[2]}`);
});

test("tab_memory_evals.jsx::MemoryEvalMetricRow names a metric whose values disagree with its card's run_stamps", t => {
  const tr = mountMetricOverThreeRuns(t, [0.9, 0.8]);
  assert.equal(tr.querySelectorAll('[data-testid="memory-eval-trend-chart"]').length, 0, 'a misaligned trend was drawn');
  const mismatch = oneByTestId(tr, 'memory-eval-trend-mismatch').textContent;
  assert.match(mismatch, /\b3\b\D+\b2\b/, `the mismatch must name both counts, runs first: ${mismatch}`);
  const footers = [...tr.querySelectorAll('div')].map(div => div.textContent).filter(text => /\bpts\b/.test(text));
  assert.deepEqual(footers, ['2 pts'], 'the footer must count the values the trend states read, not the run_stamps');
});

// ── The section's structure and data ─────────────────────────────────────

const MEMORY_EVALS_PATH = '/api/v2/dashboard/memory-evals';
const EMPTY_TESTID = 'memory-eval-empty';
const ISSUES_TESTID = 'memory-eval-issues';

function byTestId(root, testId) {
  return [...root.querySelectorAll(`[data-testid="${testId}"]`)];
}

// The header's 'generated …' line.
function generatedLines(container) {
  return [...container.querySelectorAll('span')].map(span => span.textContent).filter(text => text.startsWith('generated'));
}

// Each eval card's panel, in rendered order.
function cardPanels(container) {
  return [...container.querySelectorAll('.panel')].filter(panel => panel.querySelector('table'));
}

function cardTitle(panel) {
  return panel.querySelector('.panel-head > .title').textContent;
}

test('tab_memory_evals.jsx exports MemoryEvalsSection alone', t => {
  const { window } = openWindow(t);
  assert.deepEqual(own(Object.keys(window.DF_MEMORY_EVALS)), ['MemoryEvalsSection']);
});

for (const [script, global] of [
  ['tab_memory_evals.jsx', 'DF_MEMORY_EVALS_FMT'],
  ['tab_memory_evals.jsx', 'DF_CHARTS'],
  ['tab_memory_evals.jsx', 'DF_PERSISTED_STATE'],
  ['tabs.jsx', 'DF_MEMORY_EVALS'],
]) {
  test(`${script} refuses to load without ${global}`, () => {
    assertRefusesToLoad(script, global);
  });
}

test('data.js polls MEMORY_EVALS from the memory-evals endpoint, whose row lands MEMORY_EVALS alone', t => {
  const { window } = openWindow(t);
  const loader = window.DF_DATA_LOADER;
  const rows = loader.endpointsFor('24h');

  assert.equal(servingEndpoint(loader, 'MEMORY_EVALS').stateKey, loader.pollKey(MEMORY_EVALS_PATH));
  assert.ok(Object.hasOwn(rows, MEMORY_EVALS_PATH), `data.js polls no ${MEMORY_EVALS_PATH} row`);
  assert.deepEqual(own(Object.keys(rows[MEMORY_EVALS_PATH])), ['MEMORY_EVALS']);
});

test('before the first fetch the section renders the no-artifacts placeholder and nothing else of a payload', t => {
  const harness = openWindow(t);
  const { window } = harness;
  const { container } = harness.mount(window.DF_MEMORY_EVALS.MemoryEvalsSection, { onNavigate: () => {} });

  assert.equal(byTestId(container, EMPTY_TESTID).length, 1, 'the pre-fetch section must say there are no artifacts yet');
  assert.equal(container.querySelectorAll('table').length, 0, 'the pre-fetch section drew a card table');
  assert.equal(byTestId(container, 'memory-eval-storm-banner').length, 0);
  assert.equal(byTestId(container, ISSUES_TESTID).length, 0);
  assert.deepEqual(generatedLines(container), [`generated ${window.DF_MEMORY_EVALS_FMT.dash(null)}`]);
});

test('an absent eval root and an empty one render two distinct empty states', t => {
  const absent = mountMemoryEvals(t, memoryEvalsPayload({ evals: [], root_present: false }));
  const empty = mountMemoryEvals(t, memoryEvalsPayload({ evals: [], root_present: true }));

  const placeholder = oneByTestId(absent.container, EMPTY_TESTID).textContent;
  assert.equal(byTestId(empty.container, EMPTY_TESTID).length, 0, 'an empty eval root reads as an absent one');
  const notices = [...empty.container.querySelectorAll('.empty')].map(element => element.textContent);
  assert.equal(notices.length, 1, 'an empty eval root must render its own empty state');
  assert.ok(notices[0].trim().length > 0, 'the empty-root notice is blank');
  assert.notEqual(notices[0], placeholder, 'the empty-root notice repeats the no-artifacts wording');
});

test("the header reads the payload's generated_at through dash", t => {
  const generatedAt = '2026-10-14T09:58:00+00:00';
  const { window, container } = mountMemoryEvals(t, memoryEvalsPayload({ evals: [], generated_at: generatedAt }));
  assert.deepEqual(generatedLines(container), [`generated ${window.DF_MEMORY_EVALS_FMT.dash(generatedAt)}`]);
});

test('artifact issues render as an expanded notice that states the count and names every issue', t => {
  const issues = [
    memoryEvalIssue(),
    memoryEvalIssue({ kind: 'unreadable_verdicts', eval_id: null, path: null, detail: 'Expecting value: line 1 column 1' }),
  ];
  const { window, container } = mountMemoryEvals(t, memoryEvalsPayload({ evals: [], issues }));
  const { dash } = window.DF_MEMORY_EVALS_FMT;

  const notice = oneByTestId(container, ISSUES_TESTID);
  assert.equal(notice.closest('details'), null, 'the issues notice is folded inside a <details>');
  const [head, ...lines] = [...notice.children].map(child => child.textContent);
  assert.match(head, new RegExp(`\\b${issues.length}\\b`), `the notice does not state the count: ${head}`);
  assert.equal(lines.length, issues.length, 'one line per issue');
  issues.forEach((issue, i) => {
    for (const part of [issue.kind, dash(issue.eval_id), dash(issue.path), dash(issue.detail)]) {
      assert.ok(lines[i].includes(part), `issue ${i} does not name ${part}: ${lines[i]}`);
    }
  });
});

test('a payload with no artifact issues renders no issues notice', t => {
  const { container } = mountMemoryEvals(t, memoryEvalsPayload({ evals: [memoryEvalCard(MEMORY_EVAL_ID, [memoryEvalMetric()])] }));
  assert.equal(byTestId(container, ISSUES_TESTID).length, 0);
});

test("one card per eval in payload order, each with its run's stamp and age, a stale one hinted muted", t => {
  const stale = { ...memoryEvalCard('e2-graph-integrity', [memoryEvalMetric()]), stale: true, latest_run_age_seconds: 200000 };
  const fresh = { ...memoryEvalCard(MEMORY_EVAL_ID, [memoryEvalMetric()]), latest_run_stamp: null, latest_run_age_seconds: null };
  const evals = [stale, fresh];
  const { window, container } = mountMemoryEvals(t, memoryEvalsPayload({ evals }));
  const { dash, ageText } = window.DF_MEMORY_EVALS_FMT;

  const panels = cardPanels(container);
  assert.deepEqual(panels.map(cardTitle), evals.map(ev => ev.eval_id));
  panels.forEach((panel, i) => {
    const ev = evals[i];
    assert.equal(
      panel.querySelector('.panel-head > .meta').textContent,
      `${dash(ev.latest_run_stamp)} · ${ageText(ev.latest_run_age_seconds)}`,
    );
  });
  const [staleBadges, freshBadges] = panels.map(panel => [...panel.querySelector('.panel-head').querySelectorAll('.badge')]);
  assert.equal(staleBadges.length, 1, 'a stale card must carry one hint badge');
  assert.ok(staleBadges[0].classList.contains('muted'), staleBadges[0].className);
  assert.ok(!staleBadges[0].classList.contains('bad'), 'staleness is a hint, never an alarm');
  assert.equal(freshBadges.length, 0, 'a fresh card carries a staleness badge');
});

test('a truncated card names both its shown and on-disk run counts on one line; an untruncated card names none', t => {
  const truncated = { ...memoryEvalCard('e2-graph-integrity', [memoryEvalMetric()]), truncated: true, run_count: 2, runs_on_disk: 7 };
  const whole = memoryEvalCard(MEMORY_EVAL_ID, [memoryEvalMetric()]);
  const { container } = mountMemoryEvals(t, memoryEvalsPayload({ evals: [truncated, whole] }));

  const countLines = (panel, ev) => [...panel.querySelector('.panel-body').children].filter(
    child => child.tagName === 'DIV' && new RegExp(`\\b${ev.run_count}\\b\\D+\\b${ev.runs_on_disk}\\b`).test(child.textContent),
  );
  const [truncatedPanel, wholePanel] = cardPanels(container);
  assert.equal(countLines(truncatedPanel, truncated).length, 1, 'the truncation must be disclosed with both counts');
  assert.equal(countLines(wholePanel, whole).length, 0, 'an untruncated card disclosed a truncation');
});

test("absent scalars read as dash's em-dash, zeros as 0, and the Kind cell shows kind and rule_kind", t => {
  const absent = memoryEvalMetric({
    metric_id: 'absent', value: null, current_value: null, n: null, denominator: null, direction: null,
  });
  const zero = memoryEvalMetric({
    metric_id: 'zero', kind: 'count', rule_kind: 'count-ceiling', value: 0, current_value: 0, n: 0, denominator: 0,
  });
  const metrics = [absent, zero];
  const { window, container } = mountMemoryEvals(t, memoryEvalsPayload({ evals: [memoryEvalCard(MEMORY_EVAL_ID, metrics)] }));
  const { dash } = window.DF_MEMORY_EVALS_FMT;

  const [absentRow, zeroRow] = metricRowElements(container, metrics).map(row => [...row.tr.children]);
  // Judged, Artifact, n, Denom, Direction.
  assert.deepEqual(absentRow.slice(3, 8).map(td => td.textContent), Array(5).fill(dash(null)));
  assert.deepEqual(zeroRow.slice(3, 7).map(td => td.textContent), ['0', '0', '0', '0']);
  const kind = zeroRow[1];
  assert.equal(kind.firstChild.textContent, zero.kind);
  assert.equal(kind.querySelector('div').textContent, zero.rule_kind);
});

// ── The trend cell ───────────────────────────────────────────────────────

const TREND_STATES = [
  'memory-eval-trend-chart',
  'memory-eval-trend-no-kind',
  'memory-eval-trend-mismatch',
  'memory-eval-trend-no-runs',
  'memory-eval-trend-all-gaps',
];

// Which of the five trend states `tr` renders.
function trendStates(tr) {
  return TREND_STATES.filter(testId => tr.querySelector(`[data-testid="${testId}"]`));
}

// The trend cell's 'N pts' footer lines.
function trendFooters(tr) {
  return [...tr.querySelectorAll('div')].map(div => div.textContent).filter(text => /\bpts\b/.test(text));
}

// What the DF_CHARTS primitive `name` draws of `values` in the section's
// colour, mounted on its own in the same window.
function drawing(harness, name, values) {
  const { DF_CHARTS } = harness.window;
  return harness.mount(DF_CHARTS[name], { values, color: DF_CHARTS.PALETTE.accent }).container.innerHTML;
}

// The one metric row of a card over `runStamps` holding `metric`, and the
// metric's trend values as the window holds them.
function mountTrendRow(t, metric, runStamps = THREE_RUN_STAMPS) {
  const mounted = mountMemoryEvals(t, memoryEvalsPayload({ evals: [memoryEvalCard(MEMORY_EVAL_ID, [metric], runStamps)] }));
  const [{ tr }] = metricRowElements(mounted.container, [metric]);
  const values = mounted.window.DF_DATA.MEMORY_EVALS.evals[0].metrics[0].trend.values;
  return { ...mounted, tr, values };
}

for (const { kind, primitive, other, values } of [
  { kind: 'proportion', primitive: 'Sparkline', other: 'StepSpark', values: [0.9, 0.7, 0.8] },
  { kind: 'tripwire', primitive: 'StepSpark', other: 'Sparkline', values: [0, 1, 1] },
]) {
  test(`a '${kind}' metric's trend cell holds exactly DF_CHARTS.${primitive}'s drawing of its values`, t => {
    const metric = memoryEvalMetric({ kind, rule_kind: kind, trend: { values } });
    const { harness, tr, values: seeded } = mountTrendRow(t, metric);
    const expected = drawing(harness, primitive, seeded);
    assert.notEqual(expected, drawing(harness, other, seeded), `precondition: ${primitive} and ${other} draw the series differently`);

    assert.equal(oneByTestId(tr, 'memory-eval-trend-chart').innerHTML, expected);
  });
}

test('a holed trend is drawn verbatim, holes included, and its unusable runs are disclosed', t => {
  const metric = memoryEvalMetric({ trend: { values: [0.9, null, 0.8] } });
  const { window, harness, tr, values } = mountTrendRow(t, metric);
  const gaps = window.DF_MEMORY_EVALS_FMT.trendGaps(values);
  assert.ok(gaps > 0, 'precondition: the series has a hole');
  const verbatim = drawing(harness, 'Sparkline', values);
  assert.notEqual(verbatim, drawing(harness, 'Sparkline', values.filter(v => v !== null)), 'precondition: compacting redraws');

  const chart = oneByTestId(tr, 'memory-eval-trend-chart');

  assert.equal(chart.innerHTML, verbatim, 'the holed series was not drawn verbatim');
  const span = `${THREE_RUN_STAMPS[0]} → ${THREE_RUN_STAMPS[2]}`;
  assert.equal(chart.title, `${span} · ${gaps} of ${THREE_RUN_STAMPS.length} runs produced no usable sample`);
  assert.deepEqual(trendFooters(tr), [`${values.length} pts · ${gaps} unusable`]);
});

for (const { arm, metric, runStamps = MEMORY_EVAL_RUN_STAMPS, state, names } of [
  {
    arm: 'an unknown kind',
    metric: memoryEvalMetric({ kind: 'mystery', trend: { values: [0.9, 0.8] } }),
    state: 'memory-eval-trend-no-kind',
    names: /\bmystery\b/,
  },
  {
    arm: 'a metric with no runs',
    metric: memoryEvalMetric({ trend: { values: [] } }),
    runStamps: [],
    state: 'memory-eval-trend-no-runs',
  },
  {
    arm: 'runs with no usable sample',
    metric: memoryEvalMetric({ trend: { values: [null, null] } }),
    state: 'memory-eval-trend-all-gaps',
    names: /\b2\b/,
  },
  {
    arm: 'an unknown kind whose values also disagree with the run_stamps',
    metric: memoryEvalMetric({ kind: 'mystery', trend: { values: [0.9] } }),
    state: 'memory-eval-trend-no-kind',
    names: /\bmystery\b/,
  },
]) {
  test(`the trend cell of ${arm} renders its own state alone, and no chart`, t => {
    const { tr } = mountTrendRow(t, metric, runStamps);

    assert.deepEqual(trendStates(tr), [state]);
    if (names) assert.match(oneByTestId(tr, state).textContent, names);
  });
}

test("a stray trend.labels does not title the chart: the card's run_stamps do", t => {
  const labels = ['2026-06-01', '2026-06-02', '2026-06-03'];
  const metric = memoryEvalMetric({ trend: { values: [0.9, 0.8, 0.9], labels } });
  const { tr } = mountTrendRow(t, metric);

  const chart = oneByTestId(tr, 'memory-eval-trend-chart');

  assert.equal(chart.title, `${THREE_RUN_STAMPS[0]} → ${THREE_RUN_STAMPS[2]}`);
  assert.ok(!chart.title.includes(labels[0]), chart.title);
});
