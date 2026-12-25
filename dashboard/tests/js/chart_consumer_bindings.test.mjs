// A served .jsx that destructures a window.DF_CHARTS name and never uses it
// makes a false claim about what its tab draws: HBarChart once looked like it
// had five call sites when it had two (task 3681). Bindings are resolved by
// the browser's own Babel build's scope analysis, so a JSX element counts as a
// use and a comment or a string does not.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';

import { REDUX_DIR, babelScriptSrcs, loadVendoredBabel, readIndexHtml } from './_served_bundle.mjs';

// Loaded once: loadVendoredBabel re-hashes the vendored copy on every call.
const babel = loadVendoredBabel();

function isWindowDfCharts(node) {
  return (
    node?.type === 'MemberExpression' &&
    !node.computed &&
    node.object.type === 'Identifier' &&
    node.object.name === 'window' &&
    node.property.type === 'Identifier' &&
    node.property.name === 'DF_CHARTS'
  );
}

// Every local name `source` binds by a `const { ... } = window.DF_CHARTS`, at
// any depth, and those its own scope never references: a destructure inside a
// component body is checked against that body, not against a same-named
// top-level binding. Only that destructure shape is examined: a namespace
// binding (`const C = window.DF_CHARTS`) is used by name, and its member reads
// are not a list. The parse needs only Babel's JSX syntax plugin, not the react
// preset: its scope tracker already counts a JSX element name as a reference.
function chartBindings(source, filename) {
  const bound = [];
  const dead = [];
  const detector = () => ({
    visitor: {
      VariableDeclarator(declarator) {
        if (!declarator.get('id').isObjectPattern() || !isWindowDfCharts(declarator.node.init)) return;
        for (const name of Object.keys(declarator.get('id').getBindingIdentifiers())) {
          bound.push(name);
          if (!declarator.scope.getBinding(name).referenced) dead.push(name);
        }
      },
    },
  });
  babel.transform(source, { filename, parserOpts: { plugins: ['jsx'] }, plugins: [detector], code: false });
  return { bound, dead };
}

function deadChartBindings(source, filename) {
  return chartBindings(source, filename).dead;
}

// Each served .jsx's DF_CHARTS bindings, computed once on first use, so the two
// served-file checks below share one parse of every file.
let servedCensus;
function servedJsxBindings() {
  servedCensus ??= babelScriptSrcs(readIndexHtml()).map(file => ({
    file,
    ...chartBindings(fs.readFileSync(path.join(REDUX_DIR, file), 'utf8'), file),
  }));
  return servedCensus;
}

test('no served .jsx binds a window.DF_CHARTS name it never references', () => {
  const offenders = servedJsxBindings()
    .filter(({ dead }) => dead.length > 0)
    .map(({ file, dead }) => `${file}: ${dead.join(', ')}`);

  assert.deepEqual(
    offenders,
    [],
    'these served .jsx files destructure window.DF_CHARTS names they never reference. Delete the binding, not the ' +
      'component: charts.jsx keeps every primitive and its DF_CHARTS registration whatever renders it today.',
  );
});

test('the census of window.DF_CHARTS destructure bindings is not vacuous', () => {
  const census = Object.fromEntries(
    servedJsxBindings()
      .map(({ file, bound }) => [file, bound.length])
      .filter(([, count]) => count > 0),
  );
  const total = Object.values(census).reduce((sum, count) => sum + count, 0);

  assert.ok(
    Object.keys(census).length >= 4 && total >= 18,
    `the DF_CHARTS destructures found ${Object.keys(census).length} file(s) and ${total} binding(s), under the floor of ` +
      '4 files and 18 bindings, so the check above would pass on nothing. Measured at task 9884 (drift context, not a ' +
      'pin): 7 files, 28 bindings (tabs 12, tab_overview 4, tab_quality 4, tab_curator 3, tab_memory_evals 3, ' +
      `tab_tasks 1, prd_lanes 1). Found: ${JSON.stringify(census)}`,
  );
});

// The two consumers as they stood before task 3681 deleted their dead
// bindings (15889b4777^), frozen verbatim; carried over from the retired
// Python check this file replaced.
const PRE_FIX_TAB_OVERVIEW = `/* Overview tab — command-center grid */
const { Sparkline, LineChart, StackedAreaChart, BarChart, HBarChart, Donut, StatTile, HistBar, PALETTE: P } = window.DF_CHARTS;
const { Glyph, LiveFeed } = window.DF_SHELL;

function Overview() {
  return (
    <div>
      <StatTile label="tasks" />
      <Sparkline values={[1, 2]} color={P.accent} />
      <LineChart series={[]} />
      <Glyph name="dot" />
    </div>
  );
}
`;

const PRE_FIX_TABS = `/* Remaining tabs: orchestrators, performance, memory, recon, merge, costs, burndown */
const { Sparkline: SP, LineChart: LC, StackedAreaChart: SA, BarChart: BC, HBarChart: HBC, Donut: DN, StatTile: ST, HistBar: HB, PALETTE: CP, deriveVelocitySeries, defaultSmoothingForWindow, smoothingLabelToSeconds, SMOOTHING_OPTIONS } = window.DF_CHARTS;

function CostsTab() {
  const series = deriveVelocitySeries([]);
  const smoothing = defaultSmoothingForWindow(SMOOTHING_OPTIONS[0]);
  return (
    <div>
      <SP values={series} /><LC series={[]} /><SA stacks={[]} /><BC values={[]} />
      <HBC rows={[]} /><DN data={[]} /><ST label="spend" />
      <span style={{ color: CP.fg2 }}>{smoothingLabelToSeconds(smoothing)}</span>
    </div>
  );
}
`;

// The HistBar alias, not the canonical name, is what tabs.jsx bound dead.
const PRE_FIX_SOURCES = [
  { file: 'tab_overview.jsx', source: PRE_FIX_TAB_OVERVIEW, dead: ['StackedAreaChart', 'BarChart', 'HBarChart', 'Donut', 'HistBar'] },
  { file: 'tabs.jsx', source: PRE_FIX_TABS, dead: ['HB'] },
];

for (const { file, source, dead } of PRE_FIX_SOURCES) {
  test(`the detector reports exactly the dead bindings of the pre-task-3681 ${file}`, () => {
    assert.deepEqual(deadChartBindings(source, file), dead);
  });

  test(`the detector reports no binding the pre-task-3681 ${file} references`, () => {
    const { bound, dead: reported } = chartBindings(source, file);
    const live = bound.filter(name => !dead.includes(name));
    assert.ok(live.length > 0, `the frozen ${file} binds no live name to check`);
    assert.deepEqual(reported.filter(name => live.includes(name)), [], `a live binding of the frozen ${file} was reported dead`);
  });
}

test('a binding mentioned only in a comment or a string is dead', () => {
  const source = `const { Donut, Sparkline } = window.DF_CHARTS;
// Donut is drawn by the Costs tab.
const caption = 'Donut';
const drawn = <Sparkline values={[caption.length]} />;
`;
  assert.deepEqual(deadChartBindings(source, 'probe.jsx'), ['Donut']);
});

test('a binding shadowed by an inner parameter, and used only there, is dead', () => {
  const source = `const { Donut } = window.DF_CHARTS;
function draw(Donut) {
  return <Donut data={[]} />;
}
`;
  assert.deepEqual(deadChartBindings(source, 'probe.jsx'), ['Donut']);
});

test('a destructure inside a component body is examined, against that body', () => {
  const source = `const { Donut } = window.DF_CHARTS;
function CostsPanel() {
  const { Donut, Sparkline } = window.DF_CHARTS;
  return <Sparkline values={[]} />;
}
const QualityPanel = () => {
  if (true) {
    const { HistBar, BarChart } = window.DF_CHARTS;
    return <HistBar values={[]} />;
  }
  return null;
};
const drawn = <Donut data={[]} />;
`;
  // The top-level Donut is drawn; CostsPanel's own Donut, which shadows it, is
  // not, and neither is the block-scoped BarChart.
  assert.deepEqual(chartBindings(source, 'probe.jsx'), {
    bound: ['Donut', 'Donut', 'Sparkline', 'HistBar', 'BarChart'],
    dead: ['Donut', 'BarChart'],
  });
});

test('a namespace binding of window.DF_CHARTS is not examined', () => {
  const source = `const C = window.DF_CHARTS;
const AGE = window.DF_CHARTS.DATUM_AGE_STYLE;
`;
  assert.deepEqual(chartBindings(source, 'probe.jsx'), { bound: [], dead: [] });
});
