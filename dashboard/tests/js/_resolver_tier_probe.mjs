// Reports what the frontend does with a resolver-tier vocabulary:
// `node _resolver_tier_probe.mjs '<JSON list of tiers>'`. The Python mirror
// test reads it (dashboard/tests/test_resolver_tier_vocabulary_mirror.py),
// handing it escalation.classify.RESOLVER_TIERS, which only Python can import.
//
// Prints one JSON object on stdout:
//   flow   — the flow layout's tier column (esc_flow_layout.js::aggregateFlow)
//            for one flow row per tier, handed in REVERSE order;
//   stacks — [{key, color}] of the analytics tab's tier-absorption chart, as
//            tab_escalation_analytics.jsx hands it to DF_CHARTS.StackedAreaChart,
//            for one week counting each tier once.
// Both are read in the jsdom harness over the real scripts (dom_harness.mjs).
//
// Exits 2 on a missing or malformed tier list, and 1 when the tab did not draw
// exactly one tier-absorption chart or the window wrote to console.error.
//
// A helper module, not a test: the `*.test.mjs` glob skips it.
import { buildDashboardWindow, seedDashboardData } from './dom_harness.mjs';
import { escalationAnalytics, receiptsFor } from './wire_fixtures.mjs';

function fail(code, why) {
  process.stderr.write(`${why}\n`);
  process.exit(code);
}

let tiers;
try {
  tiers = JSON.parse(process.argv[2]);
} catch (err) {
  fail(2, `the tier list must be a JSON list of strings: ${err}`);
}
if (!Array.isArray(tiers) || tiers.length === 0 || !tiers.every(tier => typeof tier === 'string')) {
  fail(2, `the tier list must be a non-empty JSON list of strings: ${process.argv[2]}`);
}

const harness = buildDashboardWindow();
const { window } = harness;
let report;
try {
  const generatedAt = escalationAnalytics([]).generated_at;
  const date = generatedAt.slice(0, 10);
  const flowRows = [...tiers].reverse().map(tier => ({ date, source: 'implementer', level: 1, tier, class: 'benign', n: 1 }));
  const flow = window.DF_ESC_FLOW_LAYOUT.aggregateFlow(flowRows).columns[2].map(node => node.id);

  // Every week is in scope under 'all', whatever the week key's age.
  window.localStorage.setItem('df.escanalytics.window', JSON.stringify('all'));
  const C = window.DF_CHARTS;
  const real = C.StackedAreaChart;
  // The tier-absorption chart is the one labelled by ISO week; the Origin
  // chart, drawn when a fixture serves daily_by_source, is labelled by date.
  const drawn = [];
  C.StackedAreaChart = props => {
    if ((props.labels || []).some(label => /-W\d\d$/.test(label))) drawn.push(props.stacks);
    return window.React.createElement(real, props);
  };
  const week = { [`${date.slice(0, 4)}-W41`]: Object.fromEntries(tiers.map(tier => [tier, 1])) };
  seedDashboardData(window, {
    ESCALATION_ANALYTICS: escalationAnalytics([{ project: 'p', workflow: { tier_weekly: week } }]),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ESCALATION_ANALYTICS']),
  });
  harness.mount(window.DF_TABS.EscalationAnalyticsTab, { projectFilter: [] });

  if (drawn.length !== 1) fail(1, `the analytics tab drew ${drawn.length} tier-absorption charts, not one`);
  if (harness.consoleErrors.length > 0) fail(1, `the window wrote to console.error: ${harness.consoleErrors.join('\n')}`);
  report = { flow: [...flow], stacks: drawn[0].map(({ key, color }) => ({ key, color })) };
} finally {
  harness.close();
}
process.stdout.write(`${JSON.stringify(report)}\n`);
