// MergeTab's render seams (tabs.jsx::MergeTab): each merge-queue reading the
// tab draws must reach the DOM as merge_queue.js decides it. The real .jsx
// renders in a jsdom window (dom_harness.mjs); every expected value comes from
// calling the merge_queue.js helper itself, never from source text.
//
// A separate file from jsx_render.test.mjs because its subject is one tab;
// each file pays the Babel compile once, in its own process.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { openWindow, panelTitled, statTile } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  mergeActiveRow,
  mergeQueueBlock,
  mergeRecentRow,
  receiptsFor,
  servingEndpoint,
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

test('tabs.jsx::MergeTab sets Latency centiles, Speculative merge and Live merge metrics in one row, each card weighted by its count of numbers', t => {
  const { container } = mountMergeTab(t, mergeQueueBlock({ bucketMinutes: 60 }));
  const titles = ['Latency centiles', 'Speculative merge', 'Live merge metrics'];
  const cards = titles.map(title => panelTitled(container, title));

  const row = cards[0].parentElement;
  assert.ok(cards.every(card => card.parentElement === row), 'the number cards must share one row');
  assert.ok(row.classList.contains('number-cards'), 'the shared row must be a .number-cards flex row');
  assert.ok(row.classList.contains('col-span-12'), 'the number-card row must span the whole project row');
  assert.ok(row.parentElement.classList.contains('cols-12'), "the number-card row must sit in the project's 12-column grid");
  assert.deepEqual([...row.children].map(panelTitleOf), titles, 'the row must hold exactly the three number cards, in order');
  const counts = cards.map(card => card.querySelector('.panel-body').children.length);
  assert.deepEqual(counts, [4, 3, 2]);
  assert.deepEqual(cards.map(card => Number(card.style.flexGrow)), counts, 'each card must be weighted by its count of numbers');
  const basisPerNumber = cards.map((card, i) => parseFloat(card.style.flexBasis) / counts[i]);
  assert.ok(basisPerNumber[0] > 0, `each card must carry a positive flex basis: ${cards.map(card => card.style.flexBasis)}`);
  assert.ok(basisPerNumber.every(basis => basis === basisPerNumber[0]), `each card's flex basis must be proportional to its count of numbers: ${cards.map(card => card.style.flexBasis)}`);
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
