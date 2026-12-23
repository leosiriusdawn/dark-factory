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
  click,
  oneByTestId,
  openWindow,
  spansDescribedBy,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  memoryEvalCard,
  memoryEvalEscalation,
  memoryEvalMetric,
  memoryEvalVerdict,
  memoryEvalsPayload,
  receiptsFor,
} from './wire_fixtures.mjs';

// ── The memory-eval section (tab_memory_evals.jsx::MemoryEvalsSection) ──

const MEMORY_EVAL_ID = 'e1-retrieval-health';
const TRIPWIRE = 'topic-canonical-present';

// The section mounted over `payload`, with every onNavigate call recorded.
function mountMemoryEvals(t, payload) {
  const harness = openWindow(t);
  const { window } = harness;
  seedDashboardData(window, {
    MEMORY_EVALS: payload,
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['MEMORY_EVALS']),
  });
  const navigations = [];
  const { container } = harness.mount(window.DF_MEMORY_EVALS.MemoryEvalsSection, {
    onNavigate: (...args) => navigations.push(args),
  });
  return { window, container, navigations };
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
