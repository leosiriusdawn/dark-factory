// MergeTab's render seams (tabs.jsx::MergeTab): each merge-queue reading the
// tab draws must reach the DOM as merge_queue.js decides it. The real .jsx
// renders in a jsdom window (dom_harness.mjs); every expected value comes from
// calling the merge_queue.js helper itself, never from source text.
//
// A separate file from jsx_render.test.mjs because its subject is one tab;
// each file pays the Babel compile once, in its own process.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { assertRefusesToLoad, openWindow, panelTitled, statTile, view } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  mergeActiveRow,
  mergeQueueBlock,
  mergeRecentRow,
  mergeTrainEvent,
  mergeVerifyRow,
  receiptsFor,
  recentVerifiesValue,
  servingEndpoint,
  verifyRow,
  verifyingNowValue,
  wireDatum,
} from './wire_fixtures.mjs';

const PROJECT = 'p';

// ── The throughput panel's trailing window (merge_queue.js::landingRateCaption) ──
// The panel names the trailing window the server counted each point over; a
// rate that names none names no window.

for (const trailingMinutes of [1440, 10080, null]) {
  test(`tabs.jsx::MergeTab titles its throughput panel with landingRateCaption for trailing_minutes ${trailingMinutes}`, t => {
    const harness = openWindow(t);
    const block = mergeQueueBlock({ bucketMinutes: 60, trailingMinutes });
    seedDashboardData(harness.window, {
      MERGE_QUEUE: { [PROJECT]: block },
      __receipt: receiptsFor(harness.window.DF_DATA_LOADER, ['MERGE_QUEUE']),
    });
    const { container } = harness.mount(harness.window.DF_TABS.MergeTab, { projectFilter: [] });

    const titles = [...container.querySelectorAll('.panel-head > .title')]
      .map(title => title.textContent)
      .filter(text => text.startsWith('Throughput'));
    const caption = harness.window.DF_MERGE_QUEUE.landingRateCaption(block.landing_rate.value);
    assert.deepEqual(titles, [`Throughput · ${caption}`]);
  });
}

// ── An unread runs.db (merge_queue.js::attemptsOver, worstP95Over, projectAttempts) ──
// A project whose runs.db could not be read renders every runs.db reading as
// unknown: no measured-looking 0, and no chart drawn over nothing.

function mountMergeTab(t, block) {
  const harness = openWindow(t);
  seedDashboardData(harness.window, {
    MERGE_QUEUE: { [PROJECT]: block },
    __receipt: receiptsFor(harness.window.DF_DATA_LOADER, ['MERGE_QUEUE']),
  });
  const { container } = harness.mount(harness.window.DF_TABS.MergeTab, { projectFilter: [] });
  return { harness, container };
}

test('tabs.jsx::MergeTab renders an unread runs.db as unknown, never as measured zeros', t => {
  const { harness, container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, unread: true }));
  const DF = harness.window.DF_DATA;
  const { attemptsOver, worstP95Over, projectAttempts } = harness.window.DF_MERGE_QUEUE;
  const { datumView, EM_DASH } = harness.window.DF_DATUM;

  const merges = datumView(attemptsOver(DF, null)).text;
  assert.equal(merges, EM_DASH);
  assert.equal(statTile(container, 'Merges (window)').querySelector('.val').textContent, merges);
  const worst = datumView(worstP95Over(DF, null)).text;
  assert.equal(worst, EM_DASH);
  assert.equal(statTile(container, 'p95 latency · worst project').querySelector('.val').textContent, worst);

  const pips = [...container.querySelectorAll('.pip')].map(pip => pip.textContent);
  assert.ok(pips.includes(`${datumView(projectAttempts(DF, PROJECT)).text} attempts`), JSON.stringify(pips));
  assert.ok(!pips.some(text => text.startsWith('0 attempts')), `an unread project reads a measured 0: ${JSON.stringify(pips)}`);
  for (const prefix of ['Outcomes', 'Throughput']) {
    assert.equal(panelTitled(container, prefix).querySelector('svg'), null, `${prefix} draws a chart over an unread window`);
  }
});

test('tabs.jsx::MergeTab counts a measured window\'s attempts with attemptCount', t => {
  const block = mergeQueueBlock({ bucketMinutes: 60, outcomes: { done: 3, conflict: 2 } });
  const { harness, container } = mountMergeTab(t, block);

  const count = harness.window.DF_MERGE_QUEUE.attemptCount(block.attempts.value);
  assert.equal(count, 5);
  assert.equal(statTile(container, 'Merges (window)').querySelector('.val').textContent, String(count));
  for (const prefix of ['Outcomes', 'Throughput']) {
    assert.notEqual(panelTitled(container, prefix).querySelector('svg'), null, `${prefix} draws no chart over a measured window`);
  }
});

// ── A retired outcome in the Outcomes legend (redux_api.py::_shape_outcomes families) ──
// A recorded code no OutcomeKind member names is served the family 'retired',
// and its legend row says so; a member's row carries no such mark.

function outcomeLegendRow(container, label) {
  const panel = panelTitled(container, 'Outcomes');
  const cell = [...panel.querySelectorAll('span')].find(span => span.firstChild?.nodeValue === label);
  assert.ok(cell, `no Outcomes legend entry reads ${label}`);
  return cell.parentElement;
}

test('tabs.jsx::MergeTab marks a retired outcome\'s legend row retired, and a member\'s not at all', t => {
  const block = mergeQueueBlock({
    bucketMinutes: 60,
    outcomes: { done: 3, superseded: 1 },
    outcomeFamilies: { done: 'terminal_success', superseded: 'retired' },
  });
  const { container } = mountMergeTab(t, block);
  const { labels, families } = block.attempts.value.outcomes;

  const retired = labels[families.indexOf('retired')];
  const retiredMark = outcomeLegendRow(container, retired).querySelector('.outcome-family-mark');
  assert.ok(retiredMark, `the legend row of ${retired} carries no retired mark`);
  assert.equal(retiredMark.textContent, families[labels.indexOf(retired)]);

  const member = labels[families.indexOf('terminal_success')];
  assert.equal(outcomeLegendRow(container, member).querySelector('.outcome-family-mark'), null);
});

// ── The headline totals over several projects (merge_queue.js::totalHint) ──
// A present-but-unread project makes a total a '≥' over the readable ones,
// and the tile's hint names it; a project with no runs.db file is outside the
// runs.db totals, so it is named nowhere. Its own pips still read unknown.

test('tabs.jsx::MergeTab serves a lower-bound total naming the unreadable project, and leaves a project with no runs.db out', t => {
  const harness = openWindow(t);
  const stoppedProbe = wireDatum(null, { as_of: null, state: 'unknown', reason: 'connect refused; no sample in the history window' });
  seedDashboardData(harness.window, {
    MERGE_QUEUE: {
      [PROJECT]: mergeQueueBlock({ bucketMinutes: 60, outcomes: { done: 3 } }),
      hive: { ...mergeQueueBlock({ bucketMinutes: 60, unread: true }), in_queue: stoppedProbe, active_spark: { labels: [], values: [] } },
      ghost: mergeQueueBlock({ bucketMinutes: 60, noRunsDb: true }),
    },
    __receipt: receiptsFor(harness.window.DF_DATA_LOADER, ['MERGE_QUEUE']),
  });
  const { container } = harness.mount(harness.window.DF_TABS.MergeTab, { projectFilter: [] });
  const DF = harness.window.DF_DATA;
  const { attemptsOver, inQueueOver, projectAttempts, totalHint } = harness.window.DF_MERGE_QUEUE;
  const { datumView, LOWER_BOUND_PREFIX, EM_DASH } = harness.window.DF_DATUM;
  const hintOf = tile => tile.querySelector('.lbl > span')?.textContent ?? '';

  const mergesTile = statTile(container, 'Merges (window)');
  const merges = attemptsOver(DF, null);
  assert.equal(mergesTile.querySelector('.val').textContent, datumView(merges).text);
  assert.ok(datumView(merges).text.startsWith(LOWER_BOUND_PREFIX), datumView(merges).text);
  const mergesHint = hintOf(mergesTile);
  assert.ok(mergesHint.endsWith(totalHint(merges)), `"${mergesHint}" must end with totalHint()`);
  assert.ok(mergesHint.includes('hive'), mergesHint);
  assert.ok(!mergesHint.includes('ghost'), `a project with no runs.db is named: ${mergesHint}`);

  const queueTile = statTile(container, 'In queue now');
  const inQueue = inQueueOver(DF, null);
  assert.equal(queueTile.querySelector('.val').textContent, datumView(inQueue).text);
  assert.ok(datumView(inQueue).text.startsWith(LOWER_BOUND_PREFIX), datumView(inQueue).text);
  assert.equal(hintOf(queueTile), ` · ${totalHint(inQueue)}`);

  const pips = [...container.querySelectorAll('.pip')].map(pip => pip.textContent);
  const hivePip = `${datumView(projectAttempts(DF, 'hive')).text} attempts`;
  assert.equal(hivePip, `${EM_DASH} attempts`);
  assert.ok(pips.includes(hivePip), JSON.stringify(pips));
});

function withDepthValues(block, values) {
  return { ...block, depth: { ...block.depth, value: { ...block.depth.value, values } } };
}

function panelMeta(container, prefix) {
  return panelTitled(container, prefix).querySelector('.panel-head > .meta').textContent;
}

// The throughput panel reads its served rate (merge_queue.js::landingRateReading):
// a window with no landings is a measured zero, read as one and drawn as nothing.
test('tabs.jsx::MergeTab reads a window with no landings as a measured zero and draws no chart', t => {
  const { container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, rates: [] }));

  const meta = panelMeta(container, 'Throughput');
  assert.ok(meta.startsWith('0/day · no landings in this window'), meta);
  assert.equal(panelTitled(container, 'Throughput').querySelector('svg'), null);
});

test('tabs.jsx::MergeTab reads the throughput panel as the newest rate and the served window mean', t => {
  const { container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, rates: [2, 3], meanPerDay: 2 / 7 }));

  const meta = panelMeta(container, 'Throughput');
  assert.ok(meta.startsWith('now 3/day · mean 0.29/day'), meta);
});

test('tabs.jsx::MergeTab gives a window one attempt count, whatever the depth series sums to', t => {
  const block = withDepthValues(mergeQueueBlock({ bucketMinutes: 60, buckets: 3, outcomes: { done: 1 } }), [1, 0, 1]);
  const { harness, container } = mountMergeTab(t, block);
  const count = harness.window.DF_MERGE_QUEUE.attemptCount(block.attempts.value);

  const pips = [...container.querySelectorAll('.pip')].map(pip => pip.textContent);
  assert.ok(pips.includes(`${count} attempts`), JSON.stringify(pips));
  const outcomes = panelMeta(container, 'Outcomes');
  assert.ok(outcomes.startsWith(`${count} merges`), outcomes);
  assert.equal(statTile(container, 'Merges (window)').querySelector('.val').textContent, String(count));
  const throughput = panelMeta(container, 'Throughput');
  assert.doesNotMatch(throughput, /\battempts\b/);
  assert.doesNotMatch(throughput, /\bmerges\b/);
});

// ── A project's Merge-tab layout: one row of number cards, then each table on its own row ──
// jsdom lays nothing out, so the layout is read from what the browser lays it
// out by: the cards' shared row, each card's inline flex weight, and the
// tables' column spans in the project's 12-column grid.

const panelTitleOf = panel => panel.querySelector('.panel-head > .title')?.textContent;

function numberCell(card, label) {
  const cells = [...card.querySelector('.panel-body').children].filter(cell => [...cell.children].some(line => line.textContent === label));
  assert.equal(cells.length, 1, `expected exactly one number labelled "${label}"`);
  return cells[0];
}

// df's week to 2026-11-17T16:37Z, as redux_api.py::_shape_chains serves it:
// 86 of 138 deep verifies failed, and 153 items landed over them.
const DF_CHAINS = Object.freeze({
  histogram: [
    { chain_items: 1, passed: 237, total: 304 },
    { chain_items: 2, passed: 30, total: 80 },
    { chain_items: 3, passed: 22, total: 58 },
  ],
  deep_verifies: 138,
  deep_failures: 86,
  deep_fail_rate: 86 / 138,
  items_landed_via_chain: 153,
  items_landed_per_deep_verify: 153 / 138,
  excluded_legacy_depth: 0,
});

test('tabs.jsx::MergeTab sets Latency centiles, Deep chains and Live merge metrics in one row, each card weighted by its count of numbers', t => {
  // df's histogram gives the Deep chains card three bar rows: the weight
  // still counts its numbers, never its histogram rows.
  const { container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, chains: DF_CHAINS }));
  const titles = ['Latency centiles', 'Deep chains', 'Live merge metrics'];
  const cards = titles.map(title => panelTitled(container, title));

  const row = cards[0].parentElement;
  assert.ok(cards.every(card => card.parentElement === row), 'the number cards must share one row');
  assert.ok(row.classList.contains('number-cards'), 'the shared row must be a .number-cards flex row');
  assert.ok(row.classList.contains('col-span-12'), 'the number-card row must span the whole project row');
  assert.ok(row.parentElement.classList.contains('cols-12'), "the number-card row must sit in the project's 12-column grid");
  assert.deepEqual([...row.children].map(panelTitleOf), titles, 'the row must hold exactly the three number cards, in order');
  const counts = cards.map(card => card.querySelector('.panel-body').children.length);
  assert.deepEqual(counts, [4, 4, 2]);
  assert.deepEqual(cards.map(card => Number(card.style.flexGrow)), counts, 'each card must be weighted by its count of numbers');
  const basisPerNumber = cards.map((card, i) => parseFloat(card.style.flexBasis) / counts[i]);
  assert.ok(basisPerNumber[0] > 0, `each card must carry a positive flex basis: ${cards.map(card => card.style.flexBasis)}`);
  assert.ok(basisPerNumber.every(basis => basis === basisPerNumber[0]), `each card's flex basis must be proportional to its count of numbers: ${cards.map(card => card.style.flexBasis)}`);
});

// ── The Deep chains card (merge_queue.js::projectChains and its readers) ──
// Every figure is the served shared/src/shared/chain_telemetry.py summary, read
// through merge_queue.js; a window with no deep chain says so, never 0%.

const SINGLE_VERIFY_LABEL = 'single-verify pass rate (an upper bound on landings per single verify)';
const DEEP_CHAIN_LABELS = ['deep verifies', 'deep-fail rate', 'items landed / deep verify', SINGLE_VERIFY_LABEL];

// A number cell's reading span, and its hint line (undefined when it has none).
function cellReading(card, label) {
  return numberCell(card, label).querySelector('.mono > span');
}

function cellHint(card, label) {
  return numberCell(card, label).children[2]?.textContent;
}

// The bar rows NumberCard's children block draws below its numbers.
function histogramRows(card) {
  const body = card.querySelectorAll('.panel-body')[1];
  return body ? [...body.firstElementChild.children] : [];
}

// The project head's deep-fail reading, as the text of its own span.
function deepFailPips(container) {
  return [...container.querySelectorAll('span')]
    .filter(span => span.firstChild?.textContent?.startsWith('· deep-fail'))
    .map(span => span.textContent);
}

test('tabs.jsx::MergeTab reads the Deep chains card off the served chains summary', t => {
  const { harness, container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, chains: DF_CHAINS }));
  const {
    deepFailRateText, itemsPerDeepVerifyText, itemsPerDeepVerifyHint,
    singleVerifyPassText, singleVerifyPassHint, chainLengthRows, deepChainsCaption,
  } = harness.window.DF_MERGE_QUEUE;
  const card = panelTitled(container, 'Deep chains');

  assert.equal(card.querySelector('.panel-body').children.length, 4, 'the card must hold exactly four numbers');
  const texts = [
    String(DF_CHAINS.deep_verifies),
    deepFailRateText(DF_CHAINS),
    itemsPerDeepVerifyText(DF_CHAINS),
    singleVerifyPassText(DF_CHAINS),
  ];
  assert.deepEqual(texts, ['138', '62%', '1.11', '0.78']);
  DEEP_CHAIN_LABELS.forEach((label, i) => {
    assert.equal(cellReading(card, label).firstChild.textContent, texts[i], `"${label}" reading`);
  });
  // Each hint is merge_queue.js's, the module its cell's reading comes from.
  assert.equal(itemsPerDeepVerifyHint(DF_CHAINS), '153/138');
  assert.equal(singleVerifyPassHint(DF_CHAINS), '237/304');
  assert.equal(cellHint(card, 'items landed / deep verify'), itemsPerDeepVerifyHint(DF_CHAINS));
  assert.equal(cellHint(card, SINGLE_VERIFY_LABEL), singleVerifyPassHint(DF_CHAINS));

  assert.equal(panelMeta(container, 'Deep chains'), deepChainsCaption(DF_CHAINS));
  const rows = histogramRows(card);
  const expected = chainLengthRows(DF_CHAINS);
  assert.equal(rows.length, expected.length, 'one bar row per served chain length');
  expected.forEach(({ label }, i) => assert.ok(rows[i].textContent.includes(label), `row ${i}: ${rows[i].textContent}`));
  assert.doesNotMatch(card.textContent, /threshold|≥\s*2|>=\s*2/, 'the card must state no deep threshold of its own');
});

test('tabs.jsx::MergeTab renders an unread chains Datum as unknown in every Deep chains cell, and draws no histogram', t => {
  const { harness, container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, unread: true }));
  const DF = harness.window.DF_DATA;
  const { datumView, EM_DASH } = harness.window.DF_DATUM;
  const chains = harness.window.DF_MERGE_QUEUE.projectChains(DF, PROJECT);
  const view = datumView(chains);
  assert.equal(view.text, EM_DASH);
  assert.ok(view.title.includes(chains.reason), `the title must carry the chains reason: ${view.title}`);
  const card = panelTitled(container, 'Deep chains');

  for (const label of DEEP_CHAIN_LABELS) {
    const reading = cellReading(card, label);
    assert.equal(reading.firstChild.textContent, EM_DASH, `"${label}" reading`);
    assert.equal(reading.title, view.title, `"${label}" reading's title`);
    assert.equal(cellHint(card, label), undefined, `"${label}" has no counts to hint at`);
  }
  assert.deepEqual(histogramRows(card), []);
});

test('tabs.jsx::MergeTab reads a measured window with no deep chain as one, never as 0%', t => {
  const { harness, container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60 }));
  const {
    projectChains, deepFailRateText, itemsPerDeepVerifyText, itemsPerDeepVerifyHint, deepChainsCaption,
  } = harness.window.DF_MERGE_QUEUE;
  const value = projectChains(harness.window.DF_DATA, PROJECT).value;
  assert.equal(value.deep_verifies, 0);
  const card = panelTitled(container, 'Deep chains');

  assert.equal(panelMeta(container, 'Deep chains'), deepChainsCaption(value));
  assert.equal(panelMeta(container, 'Deep chains'), 'no deep chains in this window');
  const rate = cellReading(card, 'deep-fail rate').firstChild.textContent;
  const perVerify = cellReading(card, 'items landed / deep verify').firstChild.textContent;
  assert.equal(rate, deepFailRateText(value));
  assert.equal(perVerify, itemsPerDeepVerifyText(value));
  for (const text of [rate, perVerify]) {
    assert.equal(text, 'no deep chains');
    assert.notEqual(text, '0%');
  }
  assert.equal(itemsPerDeepVerifyHint(value), undefined);
  assert.equal(cellHint(card, 'items landed / deep verify'), undefined, 'no ratio, so no hint');
});

for (const [arm, block, expected] of [
  ['measured', { chains: DF_CHAINS }, mq => mq.deepFailRateText(DF_CHAINS)],
  ['unread', { unread: true }, (mq, datum) => datum.EM_DASH],
]) {
  test(`tabs.jsx::MergeTab's project head reads the deep-fail rate, ${arm}`, t => {
    const { harness, container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, ...block }));
    const text = expected(harness.window.DF_MERGE_QUEUE, harness.window.DF_DATUM);

    assert.deepEqual(deepFailPips(container), [`· deep-fail ${text}`]);
  });
}

test('tabs.jsx::MergeTab shows no speculative figure, and no all-project chain figure in its headline row', t => {
  const { container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, chains: DF_CHAINS }));

  const tiles = [...container.querySelectorAll('.kpi')];
  assert.deepEqual(
    tiles.map(tile => tile.querySelector('.lbl')?.firstChild?.textContent),
    ['Merges (window)', 'In queue now', 'p95 latency · worst project'],
  );
  const headline = tiles[0].parentElement;
  assert.ok(tiles.every(tile => tile.parentElement === headline), 'the StatTiles must share the headline row');
  assert.ok(headline.classList.contains('grid') && headline.classList.contains('cols-3'), `the headline row must be a cols-3 grid: ${headline.className}`);
  const titles = [...container.querySelectorAll('.panel-head > .title')].map(title => title.textContent);
  assert.ok(!titles.some(title => title.startsWith('Speculative')), JSON.stringify(titles));
  assert.doesNotMatch(container.textContent, /speculative|spec hit/i);
});

const LIVE_METRIC_ARMS = [
  {
    arm: 'measured',
    metrics: { retries_per_landing: 1.5, landings_total: 4, drift_at_detection: { count: 2, last: 3 } },
    retries: 1.5, drift: 3, hints: ['4 landings', '2 detections'], texts: ['1.50', '3'],
  },
  {
    arm: 'empty',
    metrics: {},
    retries: undefined, drift: null, hints: ['offline', 'no conflicts'], holeTitles: ['no value in the payload', 'no drift detections'],
  },
];

for (const { arm, metrics, retries, drift, hints, texts, holeTitles } of LIVE_METRIC_ARMS) {
  test(`tabs.jsx::MergeTab renders Live merge metrics as compact readings with their hints, ${arm}`, t => {
    const { harness, container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, metrics }));
    const { plainDatum, derivedDatum, datumView, EM_DASH } = harness.window.DF_DATUM;
    const { stateKey } = servingEndpoint(harness.window.DF_DATA_LOADER, 'MERGE_QUEUE');
    const panel = panelTitled(container, 'Live merge metrics');
    assert.ok(panel.querySelector('.kpi') === null, 'Live merge metrics must render compact readings, not StatTiles');
    assert.ok(panel.querySelector('.spark') === null, 'Live merge metrics must draw no empty spark slot');

    const views = [
      datumView(plainDatum(retries, stateKey), { format: n => Number(n).toFixed(2) }),
      datumView(derivedDatum(drift, stateKey, 'no drift detections')),
    ];
    if (texts) assert.deepEqual(views.map(view => view.text), texts);
    else assert.deepEqual(views.map(view => [view.text, view.title]), holeTitles.map(title => [EM_DASH, title]));

    ['Retries / landing', 'Drift @ detect'].forEach((label, i) => {
      const cell = numberCell(panel, label);
      assert.ok(cell.textContent.includes(hints[i]), `"${label}" must show its hint "${hints[i]}": ${cell.textContent}`);
      const reading = cell.querySelector('.mono > span');
      assert.equal(reading.firstChild.textContent, views[i].text, `"${label}" reading`);
      assert.equal(reading.title, views[i].title ?? '', `"${label}" reading's title`);
    });
  });
}

for (const queued of [true, false]) {
  test(`tabs.jsx::MergeTab gives Currently queued and Recent merges each a full row${queued ? ', queued first' : ', with nothing queued'}`, t => {
    const block = mergeQueueBlock({ bucketMinutes: 60, active: queued ? [mergeActiveRow()] : [], recent: [mergeRecentRow({ taskId: '2' })] });
    const { harness, container } = mountMergeTab(t, block);
    const recent = panelTitled(container, 'Recent merges');
    const grid = recent.parentElement;
    assert.ok(grid.classList.contains('cols-12'), "Recent merges must sit in the project's 12-column grid");
    assert.ok(recent.classList.contains('col-span-12'), 'Recent merges must span the whole row');
    assert.equal(recent.querySelectorAll('tbody tr').length, 1, 'Recent merges must render its one fixture row');

    if (queued) {
      const queuedPanel = panelTitled(container, 'Currently queued');
      assert.ok(queuedPanel.parentElement === grid, "Currently queued must sit in the project's 12-column grid");
      assert.ok(queuedPanel.classList.contains('col-span-12'), 'Currently queued must span the whole row');
      assert.ok(queuedPanel.compareDocumentPosition(recent) & harness.window.Node.DOCUMENT_POSITION_FOLLOWING, 'Currently queued must come before Recent merges');
      assert.equal(queuedPanel.querySelectorAll('tbody tr').length, 1, 'Currently queued must render its one fixture row');
    } else {
      const titles = [...container.querySelectorAll('.panel-head > .title')].map(title => title.textContent);
      assert.ok(!titles.some(text => text.startsWith('Currently queued')), `nothing is queued, yet: ${JSON.stringify(titles)}`);
    }
  });
}

// ── "Verifying now" and Currently queued's "in flight ↑" (merge_queue.js::inFlightText) ──
// verifies_in_flight is the one owner of "is X verifying" (PRD D21): MergeTab
// reads the served verifying_now Datum once and hands it to both.

function inFlightCells(container, harness) {
  const queuedPanel = panelTitled(container, 'Currently queued');
  const headers = [...queuedPanel.querySelectorAll('thead th')].map(th => th.textContent);
  const column = headers.indexOf('In flight');
  assert.ok(column >= 0, `Currently queued has no In flight column: ${JSON.stringify(headers)}`);
  return [...queuedPanel.querySelectorAll('tbody tr')].map(row => row.querySelectorAll('td')[column].querySelector('span'));
}

test('tabs.jsx::MergeTab marks a queued task a verify names as in flight, and no other', t => {
  const value = verifyingNowValue({ verifies: [verifyRow({ taskId: '1' })] });
  const block = mergeQueueBlock({
    bucketMinutes: 60,
    active: [mergeActiveRow({ taskId: '1' }), mergeActiveRow({ taskId: '2' })],
    verifyingNow: wireDatum(value),
  });
  const { harness, container } = mountMergeTab(t, block);
  const { inFlightText } = harness.window.DF_MERGE_QUEUE;

  const cells = inFlightCells(container, harness);
  assert.deepEqual(cells.map(cell => cell.textContent), [inFlightText(value, '1'), inFlightText(value, '2')]);
  assert.equal(cells[0].textContent, 'in flight ↑');
  assert.equal(cells[1].textContent, '');
});

test('tabs.jsx::MergeTab reads an unknown live reading as a dash with its reason in the In flight cell', t => {
  const reason = 'the live get_merge_queue probe failed: ConnectError: refused';
  const block = mergeQueueBlock({
    bucketMinutes: 60,
    active: [mergeActiveRow({ taskId: '1' })],
    verifyingNow: wireDatum(null, { as_of: null, state: 'unknown', reason }),
  });
  const { harness, container } = mountMergeTab(t, block);
  const { EM_DASH } = harness.window.DF_DATUM;

  const [cell] = inFlightCells(container, harness);
  assert.equal(cell.textContent, EM_DASH);
  assert.equal(cell.title, reason);
});

for (const queued of [true, false]) {
  test(`tabs.jsx::MergeTab puts Verifying now on its own full row above Currently queued${queued ? '' : ', even with nothing queued'}`, t => {
    const block = mergeQueueBlock({
      bucketMinutes: 60,
      active: queued ? [mergeActiveRow()] : [],
      recent: [mergeRecentRow({ taskId: '2' })],
      verifyingNow: wireDatum(verifyingNowValue()),
    });
    const { harness, container } = mountMergeTab(t, block);
    const verifying = panelTitled(container, 'Verifying now');
    const grid = panelTitled(container, 'Recent merges').parentElement;

    assert.ok(verifying.parentElement === grid, "Verifying now must sit in the project's 12-column grid");
    assert.ok(verifying.classList.contains('col-span-12'), 'Verifying now must span the whole row');
    if (queued) {
      const queuedPanel = panelTitled(container, 'Currently queued');
      assert.ok(
        verifying.compareDocumentPosition(queuedPanel) & harness.window.Node.DOCUMENT_POSITION_FOLLOWING,
        'Verifying now must come before Currently queued',
      );
    }
  });
}

// ── "Recent verifies" (merge_verifies.jsx::RecentVerifiesPanel) ──
// MergeTab reads each project's served verifies Datum once, through
// merge_queue.js::projectVerifies, and mounts one panel per project after
// Recent merges.

function panelsTitled(container, title) {
  return [...container.querySelectorAll('.panel-head > .title')]
    .filter(head => head.textContent === title)
    .map(head => head.closest('.panel'));
}

test('tabs.jsx::MergeTab renders one Recent verifies panel per project, after Recent merges, drawing projectVerifies\' rows', t => {
  const harness = openWindow(t);
  seedDashboardData(harness.window, {
    MERGE_QUEUE: {
      [PROJECT]: mergeQueueBlock({
        bucketMinutes: 60,
        verifies: recentVerifiesValue({ rows: [mergeVerifyRow({ taskId: '41' }), mergeVerifyRow({ taskId: '42' })] }),
      }),
      hive: mergeQueueBlock({ bucketMinutes: 60, verifies: recentVerifiesValue({ rows: [mergeVerifyRow({ taskId: '51' })] }) }),
    },
    __receipt: receiptsFor(harness.window.DF_DATA_LOADER, ['MERGE_QUEUE']),
  });
  const { container } = harness.mount(harness.window.DF_TABS.MergeTab, { projectFilter: [] });
  const { projectVerifies, recentVerifyRows } = harness.window.DF_MERGE_QUEUE;

  const panels = panelsTitled(container, 'Recent verifies');
  const merges = panelsTitled(container, 'Recent merges');
  assert.equal(panels.length, 2, 'one Recent verifies panel per project');
  [PROJECT, 'hive'].forEach((pid, i) => {
    assert.ok(panels[i].parentElement === merges[i].parentElement, `${pid}'s Recent verifies must sit in its project grid`);
    assert.ok(
      merges[i].compareDocumentPosition(panels[i]) & harness.window.Node.DOCUMENT_POSITION_FOLLOWING,
      `${pid}'s Recent verifies must come after its Recent merges`,
    );
    const expected = recentVerifyRows(projectVerifies(harness.window.DF_DATA, pid)).map(row => row.taskId);
    const drawn = [...panels[i].querySelectorAll('tr[data-testid="recent-verify-row"]')]
      .map(row => row.querySelector('td').textContent);
    assert.deepEqual(drawn, expected);
  });
  assert.deepEqual(
    recentVerifyRows(projectVerifies(harness.window.DF_DATA, 'hive')).map(row => row.taskId), ['51'],
  );
});

test('tabs.jsx::MergeTab reads an unread runs.db\'s Recent verifies as unknown', t => {
  const { harness, container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, unread: true }));
  const { projectVerifies, verifiesReading } = harness.window.DF_MERGE_QUEUE;
  const { EM_DASH } = harness.window.DF_DATUM;

  const panel = panelTitled(container, 'Recent verifies');
  const expected = view(harness.window, projectVerifies(harness.window.DF_DATA, PROJECT), verifiesReading);
  assert.equal(expected.text, EM_DASH);
  assert.equal(panel.querySelector('.panel-head > .meta span').textContent, expected.text);
  assert.equal(panel.querySelectorAll('tr[data-testid="recent-verify-row"]').length, 0);
});

test('tabs.jsx refuses to load without DF_MERGE_VERIFIES', () => {
  assertRefusesToLoad('tabs.jsx', 'DF_MERGE_VERIFIES');
});

// ── The Train events table (data/merge_queue.py::recent_train_events) ──
// The server decides each row's badge and detail, so the table draws them as
// served and spells no event type: a type no tabs.jsx branch names still gets
// its served badge.

function trainEventRows(container) {
  return [...panelTitled(container, 'Train events').querySelectorAll('tbody tr')];
}

test('tabs.jsx::MergeTab draws each train event with its served badge, type and detail', t => {
  const long = `verify failed: ${'x'.repeat(200)}`;
  const served = [
    mergeTrainEvent({ eventType: 'train_future', badge: 'warn', detail: 'members: 4, 5', taskId: '5' }),
    mergeTrainEvent({ eventType: 'train_future', badge: 'bad', detail: long, taskId: '6' }),
  ];
  const { container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60, trainEvents: served }));

  const rows = trainEventRows(container);
  assert.equal(rows.length, served.length);
  rows.forEach((row, i) => {
    const [eventCell, , , detailCell] = row.querySelectorAll('td');
    const badge = eventCell.querySelector('span');
    assert.equal(badge.className, `badge ${served[i].badge}`);
    assert.equal(badge.textContent, served[i].event_type);
    assert.equal(detailCell.title, served[i].detail);
  });
  const [short, truncated] = rows.map(row => row.querySelectorAll('td')[3].textContent);
  assert.equal(short, served[0].detail);
  assert.equal(truncated, `${served[1].detail.slice(0, 120)}…`);
});
