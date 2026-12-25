// Module-contract tests for merge_queue.js, the CLIENT reader of the served
// /merge-queue Datums (in_queue, recent_total, depth, attempts, landing_rate,
// chains, verifying_now) whose server half is
// dashboard/src/dashboard/data/merge_queue.py, and of each queued row's enqueue
// instant. The MergeTab tiles, its per-project pips, the live feed and the rail
// badge all read the queue through this module, so the decisions it makes are asserted here,
// where node can execute them. tabs.jsx and app.jsx are `type="text/babel"`
// behind CDN Babel and cannot run under node; their WIRING is pinned
// structurally in Python (test_tab_merge_queue.py).
//
// Run via `node --test` (dashboard/tests/test_graph_layout_js.py's
// `**/*.test.mjs` glob auto-discovers this file).
//
// LOADED THROUGH A WINDOW SHIM, in index.html's order: merge_queue.js
// destructures window.DF_DATUM at module scope with no fallback, and datum.js
// in turn destructures window.DF_ENDPOINT_STALENESS — task_snapshot.test.mjs
// has the same shape. window_chip.js rides along because MergeTab hands
// recentTotal's value to its recentMergesCaption.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';

import staleness from '../../src/dashboard/static/redux/endpoint_staleness.js';
import {
  chainLink, chainOf, mergeVerifyRow, recentVerifiesValue, verdictVoidRow, verifyCancelRow, verifyRow,
  verifyingNowValue,
} from './wire_fixtures.mjs';

const REDUX = '../../src/dashboard/static/redux/';
const LOAD_CHAIN = ['datum.js', 'window_chip.js', 'merge_queue.js'].map(name => REDUX + name);

function loadMergeQueue() {
  const win = { DF_ENDPOINT_STALENESS: staleness };
  globalThis.window = win;
  const require = createRequire(import.meta.url);
  for (const specifier of LOAD_CHAIN) delete require.cache[require.resolve(specifier)];
  const [, , mergeQueueApi] = LOAD_CHAIN.map(specifier => require(specifier));
  return { api: mergeQueueApi, window: win };
}

const { api: mergeQueue, window: loadedWindow } = loadMergeQueue();
const {
  projectInQueue, inQueueOver, inQueueHistory, latencyCaption,
  queuedSince, recentTotal,
  projectDepth, projectAttempts, attemptCount, attemptsOver, attemptsHistory, worstP95Over,
  totalHint, projectLandingRate, landingRateCaption, landingRateReading,
  projectChains, deepFailRateText, itemsPerDeepVerifyText, itemsPerDeepVerifyHint,
  singleVerifyPassText, singleVerifyPassHint, chainLengthRows, deepChainsCaption,
  projectVerifyingNow, verifyingNowReading, verifyRows, heldRows, linkView, inFlightText,
  durationText,
  projectVerifies, verifiesReading, verifyTableTotals, recentVerifyRows, cancelledVerifyRows,
  voidedVerdictRows,
} = mergeQueue;
const { isDatum, datumView, EM_DASH, LOWER_BOUND_PREFIX, missingParts } = loadedWindow.DF_DATUM;
const { recentMergesCaption } = loadedWindow.DF_WINDOW_CHIP;

// ── Fixtures ────────────────────────────────────────────────────────────────

const MERGE_QUEUE_ENDPOINT = '/api/v2/dashboard/merge-queue';
const SERVED_AT = '2026-10-01T12:00:30+00:00';
const PROBED_AT = '2026-10-01T12:00:28+00:00';
const THREE_HOURS_EARLIER = '2026-10-01T09:00:30+00:00';
const RECEIVED_AT = 1_800_000_000_000;
const NOW = RECEIVED_AT + 1_000;
const RECEIPT = Object.freeze({ servedAt: SERVED_AT, receivedAt: RECEIVED_AT });

const T1 = '2026-10-01T11:58:00+00:00';
const T2 = '2026-10-01T11:59:00+00:00';
const T3 = '2026-10-01T12:00:00+00:00';

// A served in_queue Datum, honouring datum.py's unknown triad.
function inQueue(state, value, overrides) {
  const base =
    state === 'unknown'
      ? { value: null, as_of: null, state, reason: 'connect refused; no sample in the history window', freshness_bound_seconds: 30 }
      : { value, as_of: PROBED_AT, state, reason: state === 'fresh' ? null : 'connect refused', freshness_bound_seconds: 30 };
  return { ...base, ...overrides };
}

// One MERGE_QUEUE[label] entry: the keys these readers touch.
function entryWith(served, spark) {
  return {
    in_queue: served,
    live_probe_configured: true,
    active: [],
    active_spark: spark || { labels: [], values: [] },
  };
}

// A project the server has no live probe for: data/merge_queue.py::resolve_active
// serves it unknown, with live_probe_configured false.
function unprobedEntry(label, spark) {
  const reason = 'no live get_merge_queue probe is configured for ' + label;
  return { ...entryWith(inQueue('unknown', null, { reason }), spark), live_probe_configured: false };
}

function mqData(entries, receipt = RECEIPT) {
  return {
    MERGE_QUEUE: entries,
    __receipt: receipt ? { [MERGE_QUEUE_ENDPOINT]: receipt } : {},
  };
}

const TWO_FRESH = () => mqData({
  a: entryWith(inQueue('fresh', 2)),
  b: entryWith(inQueue('fresh', 1)),
});

// A served runs.db reading (recent_total, depth, attempts, chains), honouring the unknown triad.
function runsDbRead(state, value, overrides) {
  const base =
    state === 'unknown'
      ? { value: null, as_of: null, state, reason: 'the merge_attempt events could not be read from runs.db', freshness_bound_seconds: 30 }
      : { value, as_of: PROBED_AT, state, reason: state === 'fresh' ? null : 'measured 45s before it was served', freshness_bound_seconds: 30 };
  return { ...base, ...overrides };
}

function entryReading(recent, served = inQueue('fresh', 0)) {
  return { ...entryWith(served), recent_total: recent };
}

// A served depth series value: merge_attempt counts per bucket, its leading
// zero buckets trimmed by the shaper.
function depthSeries(labels, values) {
  return { labels, values };
}

// A served landing-rate value: landings per day at each point over the trailing
// window the server names, its leading zero points trimmed by the shaper, and
// the window mean the server counted over the whole window.
function landingRate(labels, values, trailingMinutes = 1440, windowMean = 0) {
  return { labels, values, trailing_minutes: trailingMinutes, window_mean_per_day: windowMean };
}

const UNTIMED = Object.freeze({ p50: null, p95: null, p99: null, mean_ms: null });

// A served attempts value, as redux_api.py::_shape_attempts projects one window's
// MergeAttempts: the colored outcome chart and the latency block. With no
// *latency* given, the window is untimed — no centile over zero samples.
function attemptsValue(outcomeCounts, latency) {
  const labels = Object.keys(outcomeCounts);
  const values = labels.map(label => outcomeCounts[label]);
  const attempts = values.reduce((sum, n) => sum + n, 0);
  return {
    outcomes: { labels, values, colors: labels.map(() => '#888888') },
    latency: latency || { ...UNTIMED, with_duration: 0, without_duration: attempts },
  };
}

// A timed latency block whose worst centile is *p95*.
function timedLatency(p95, withDuration, withoutDuration = 0) {
  return { p50: p95 / 2, p95, p99: p95 + 1, mean_ms: p95 / 2, with_duration: withDuration, without_duration: withoutDuration };
}

// A served chains value, as redux_api.py::_shape_chains projects one window's
// shared/src/shared/chain_telemetry.py::ChainTelemetry: the histogram a list in
// ascending chain length, beside the deep figures the shared summary computed.
// *histogram* maps chain_items to [passed, total]. The fixture derives the deep
// figures (chain_items >= 2) only so the readers run on the wire shape; no
// reader applies that threshold itself.
function chainsValue(histogram, { landed = 0 } = {}) {
  const rows = Object.entries(histogram)
    .map(([chainItems, [passed, total]]) => ({ chain_items: Number(chainItems), passed, total }))
    .sort((a, b) => a.chain_items - b.chain_items);
  const deep = rows.filter(row => row.chain_items >= 2);
  const deepVerifies = deep.reduce((sum, row) => sum + row.total, 0);
  const deepFailures = deep.reduce((sum, row) => sum + row.total - row.passed, 0);
  return {
    histogram: rows,
    deep_verifies: deepVerifies,
    deep_failures: deepFailures,
    deep_fail_rate: deepVerifies > 0 ? deepFailures / deepVerifies : null,
    items_landed_via_chain: landed,
    items_landed_per_deep_verify: deepVerifies > 0 ? landed / deepVerifies : null,
    excluded_legacy_depth: 0,
  };
}

// df's week to 2026-11-17T16:37Z: 86 of 138 deep verifies failed, and 153
// items landed over them.
const DF_HISTOGRAM = Object.freeze({ 1: [237, 304], 2: [30, 80], 3: [22, 58] });
const DF_CHAINS = chainsValue(DF_HISTOGRAM, { landed: 153 });

// One MERGE_QUEUE[label] entry carrying its depth and attempts readings.
function entryWindow(depth, attempts, served = inQueue('fresh', 0)) {
  return { ...entryWith(served), depth, attempts };
}

// A project with no runs.db file at all: data/merge_queue.py serves it
// runs_db_present false, every runs.db reading unknown saying so.
function noRunsDbEntry() {
  const absent = runsDbRead('unknown', null, { reason: 'no runs.db file exists for this project' });
  return {
    ...entryWith(inQueue('fresh', 0)),
    runs_db_present: false,
    depth: absent,
    attempts: absent,
    recent_total: absent,
    chains: absent,
  };
}

// ── verifying_now fixtures ───────────────────────────────────────────────────
// Built by wire_fixtures.mjs's chainLink / chainOf / verifyRow /
// verifyingNowValue, the builders boundary_wire_fixtures.test.mjs checks
// against the served data/merge_chains.py::VerifyingNow.to_wire, so a server
// rename fails there rather than leaving these readers green on a stale shape.

const VERIFY_STARTED = '2026-10-01T11:55:28+00:00';   // 5 min before PROBED_AT
const VERIFY_DEADLINE = '2026-10-01T13:55:28+00:00';
const BASE_SHA = '3264e904528b5c728fbe8f23ddf0e5f2eaae8e66';
const TIP_SHA = 'd8e580472bbd2639b29fe07238bb24c4624e348e';

// The committed fixture's verify and chain (shared/tests/fixtures/
// merge_queue_snapshot_chain.json), as verifyRow's and chainOf's options.
const FIXTURE_VERIFY = Object.freeze({
  taskId: '14669', host: 'verify-trial', startedAt: VERIFY_STARTED, deadlineAt: VERIFY_DEADLINE,
  baseMainSha: BASE_SHA,
});
const FIXTURE_CHAIN = Object.freeze({ ownerTaskId: '14669', tip: TIP_SHA, secondsLeft: 6948.03 });

// A served verifying_now Datum, as the probe stamps it at PROBED_AT.
function verifyingDatum(value) {
  return runsDbRead('fresh', value);
}

const PREDATES = 'orchestrator predates task 5371: its get_merge_queue reply has no restart_drain';

// ── The module ──────────────────────────────────────────────────────────────

test('the module exposes its readers and assigns window.DF_MERGE_QUEUE', () => {
  assert.deepEqual(
    Object.keys(mergeQueue).sort(),
    [
      'attemptCount', 'attemptsHistory', 'attemptsOver',
      'cancelledVerifyRows',
      'chainLengthRows', 'deepChainsCaption', 'deepFailRateText', 'durationText',
      'heldRows', 'inFlightText',
      'inQueueHistory', 'inQueueOver', 'itemsPerDeepVerifyHint', 'itemsPerDeepVerifyText',
      'landingRateCaption', 'landingRateReading', 'latencyCaption', 'linkView',
      'projectAttempts', 'projectChains', 'projectDepth',
      'projectInQueue', 'projectLandingRate', 'projectVerifies', 'projectVerifyingNow', 'queuedSince',
      'recentTotal', 'recentVerifyRows',
      'singleVerifyPassHint', 'singleVerifyPassText',
      'totalHint', 'verifiesReading', 'verifyRows', 'verifyTableTotals', 'verifyingNowReading',
      'voidedVerdictRows', 'worstP95Over',
    ],
  );
  for (const name of Object.keys(mergeQueue)) {
    assert.equal(typeof mergeQueue[name], 'function', `${name} should be a function`);
  }
  // The browser half of the dual export: tabs.jsx and app.jsx destructure this
  // global at module scope with no fallback.
  assert.equal(loadedWindow.DF_MERGE_QUEUE, mergeQueue);
});

// ── projectInQueue: the served datum, stamped with the /merge-queue receipt ─

test('projectInQueue: the served Datum, stamped with the /merge-queue receipt', () => {
  const data = TWO_FRESH();
  const wire = data.MERGE_QUEUE.a.in_queue;
  const pristine = structuredClone(wire);

  const served = projectInQueue(data, 'a');

  assert.equal(isDatum(served), true);
  assert.equal(served.value, 2);
  assert.equal(served.state, 'fresh');
  assert.equal(served.as_of, PROBED_AT);
  assert.equal(served._served_at, SERVED_AT);
  assert.equal(served._received_at, RECEIVED_AT);
  assert.notEqual(served, wire, 'the stamp must land on a copy');
  assert.deepEqual(wire, pristine, 'the wire datum was mutated');
});

test('projectInQueue: before the first /merge-queue payload, it is not yet fetched', () => {
  const served = projectInQueue(mqData({}, null), 'a');
  assert.equal(served.state, 'unknown');
  assert.equal(served.reason, 'not yet fetched');
});

test('projectInQueue: an entry without an in_queue Datum is a reasoned hole — never 0, never a throw', () => {
  const malformed = [
    ['an absent project', undefined],
    ['a null entry', null],
    ['an entry with no in_queue', { active: [] }],
    ['a bare count', entryWith(3)],
  ];
  for (const [label, entry] of malformed) {
    const entries = entry === undefined ? {} : { hive: entry };
    let served;
    assert.doesNotThrow(() => {
      served = projectInQueue(mqData(entries), 'hive');
    }, label);
    assert.equal(isDatum(served), true, label);
    assert.equal(served.state, 'unknown', label);
    assert.equal(served.value, null, label);
    assert.match(served.reason, /hive/, `${label}: the reason must name the project`);
  }
});

// ── inQueueOver: one total, a hole anywhere a hole in it ────────────────────

test('inQueueOver: null scope sums every project the payload carries', () => {
  const total = inQueueOver(TWO_FRESH(), null);
  assert.equal(total.state, 'fresh');
  assert.equal(total.value, 3);
});

test('inQueueOver: a scope sums only its own projects', () => {
  assert.equal(inQueueOver(TWO_FRESH(), ['a']).value, 2);
});

test('inQueueOver: a project whose probe failed renders its last sample with its age and why', () => {
  // THE SIGNAL. The rail badge and the tile read this one total: a failed
  // probe's last sample is still a number, but it says how old it is and why
  // it is not live, instead of passing for a confident present-tense count.
  const data = mqData({
    a: entryWith(inQueue('fresh', 2, { as_of: SERVED_AT })),
    b: entryWith(inQueue('stale', 1, { as_of: THREE_HOURS_EARLIER, reason: 'connect refused' })),
  });

  const view = datumView(inQueueOver(data, null), { now: NOW });

  assert.equal(view.text, '3');
  assert.equal(view.age, '3h');
  assert.match(view.title, /connect refused/);
});

test('inQueueOver: a probed project with no reading makes the total a lower bound naming it', () => {
  // A probe that fails with no sample in its history (an orchestrator that is
  // stopped) is a hole, not a zero: the others still count, as a floor.
  const data = mqData({
    a: entryWith(inQueue('fresh', 2)),
    b: entryWith(inQueue('unknown')),
  });

  const total = inQueueOver(data, null);

  assert.equal(total.state, 'lower_bound');
  assert.equal(datumView(total, { now: NOW }).text, `${LOWER_BOUND_PREFIX}2`);
  assert.match(total.reason, /\bb: /);
  assert.equal(totalHint(total), 'b unreadable');
});

test('inQueueOver: every probed project unreadable has no total', () => {
  const data = mqData({ a: entryWith(inQueue('unknown')), b: entryWith(inQueue('unknown')) });

  const total = inQueueOver(data, null);

  assert.equal(total.state, 'unknown');
  assert.equal(datumView(total, { now: NOW }).text, EM_DASH);
});

test('inQueueOver: a project with no live probe configured is outside the total, not a hole in it', () => {
  // A configured root may run no orchestrator at all. It has no queue this
  // dashboard can read, now or ever, so it must not blank every other
  // project's count for good. Contrast the case above: a PROBED project that
  // cannot be read is still a hole.
  const data = mqData({ ...TWO_FRESH().MERGE_QUEUE, c: unprobedEntry('c') });

  const total = inQueueOver(data, null);

  assert.equal(total.state, 'fresh');
  assert.equal(total.value, 3);
  assert.equal(inQueueOver(data, ['a', 'c']).value, 2);
});

test('inQueueOver: a scope of only unprobed projects has no total, and says why', () => {
  const total = inQueueOver(mqData({ c: unprobedEntry('c') }), null);

  assert.equal(total.state, 'unknown');
  assert.match(total.reason, /probe/);
});

test('projectInQueue: an unprobed project still reads its own served datum', () => {
  const served = projectInQueue(mqData({ c: unprobedEntry('c') }), 'c');

  assert.equal(served.state, 'unknown');
  assert.match(served.reason, /no live get_merge_queue probe is configured for c/);
});

test('inQueueOver: before the first payload, the total is not yet fetched', () => {
  const total = inQueueOver(mqData({}, null), null);
  assert.equal(total.state, 'unknown');
  assert.equal(total.reason, 'not yet fetched');
});

// ── inQueueHistory: the tile's spark, over labels every project sampled ────

test('inQueueHistory: one project is its own sampled values', () => {
  const data = mqData({ a: entryWith(inQueue('fresh', 2), { labels: [T1, T2, T3], values: [4, 3, 2] }) });
  assert.deepEqual(inQueueHistory(data, ['a']), [4, 3, 2]);
});

test('inQueueHistory: several projects sum label-wise, only where every one sampled', () => {
  // b missed the T2 sample: a sum there would be a's count passed off as the
  // fleet's, a dip that never happened.
  const data = mqData({
    a: entryWith(inQueue('fresh', 2), { labels: [T1, T2, T3], values: [4, 3, 2] }),
    b: entryWith(inQueue('fresh', 1), { labels: [T1, T3], values: [1, 1] }),
  });
  assert.deepEqual(inQueueHistory(data, ['a', 'b']), [5, 3]);
  assert.deepEqual(inQueueHistory(data, null), [5, 3]);
});

test('inQueueHistory: an unprobed project is outside the spark too', () => {
  const data = mqData({
    a: entryWith(inQueue('fresh', 2), { labels: [T1, T2], values: [4, 3] }),
    c: unprobedEntry('c'),
  });
  assert.deepEqual(inQueueHistory(data, null), [4, 3]);
  assert.deepEqual(inQueueHistory(data, ['a', 'c']), [4, 3]);
});

test('inQueueHistory: a project in scope with no samples leaves no shared label', () => {
  const data = mqData({ a: entryWith(inQueue('fresh', 2), { labels: [T1], values: [4] }) });
  assert.deepEqual(inQueueHistory(data, ['a', 'missing']), []);
});

// ── latencyCaption ──────────────────────────────────────────────────────────

test('latencyCaption: the centiles say how many attempts they were computed over', () => {
  assert.equal(
    latencyCaption({ with_duration: 167, without_duration: 79 }),
    'of 167 with recorded duration · 79 without',
  );
});

test('latencyCaption: a latency block without the split states nothing rather than a zero', () => {
  assert.equal(latencyCaption({}), '');
  assert.equal(latencyCaption(undefined), '');
});

// ── landingRateCaption / landingRateReading: the throughput panel's words ──

test('landingRateCaption: names the trailing window the server counted each point over', () => {
  assert.equal(landingRateCaption({ trailing_minutes: 360 }), 'landings/day · 6-h trailing');
  assert.equal(landingRateCaption({ trailing_minutes: 1440 }), 'landings/day · 1-day trailing');
  assert.equal(landingRateCaption({ trailing_minutes: 10080 }), 'landings/day · 7-day trailing');
  assert.equal(landingRateCaption({ trailing_minutes: 60 }), 'landings/day · 1-h trailing');
  assert.equal(landingRateCaption({ trailing_minutes: 90 }), 'landings/day · 90-min trailing');
});

test('landingRateCaption: a rate naming no usable trailing window states none', () => {
  const holes = [
    undefined, null, {}, { trailing_minutes: null }, { trailing_minutes: 0 },
    { trailing_minutes: -15 }, { trailing_minutes: 7.5 }, { trailing_minutes: '15' },
  ];
  for (const series of holes) {
    assert.equal(landingRateCaption(series), EM_DASH, JSON.stringify(series));
  }
});

test('landingRateReading: a window with no landings reads a measured zero, saying so', () => {
  assert.equal(landingRateReading(landingRate([], [])), '0/day · no landings in this window');
});

test('landingRateReading: the mean is the served window mean, not an average of the points', () => {
  assert.equal(landingRateReading(landingRate([T1, T2], [2, 3], 1440, 2 / 7)), 'now 3/day · mean 0.29/day');
});

test('landingRateReading: rates of 1 or more show at most one decimal, a trailing .0 dropped', () => {
  assert.equal(
    landingRateReading(landingRate([T1, T2], [27.43, 31], 1440, 29.24)), 'now 31/day · mean 29.2/day',
  );
  assert.equal(landingRateReading(landingRate([T1, T2], [2, 3], 1440, 4)), 'now 3/day · mean 4/day');
});

test('landingRateReading: rates below 1 keep two significant figures, never a false 0/day', () => {
  for (const [mean, text] of [[0.14, '0.14'], [1 / 30, '0.033'], [1 / 3650, '0.00027']]) {
    const reading = landingRateReading(landingRate([T1, T2], [2, 3], 1440, mean));
    assert.equal(reading, `now 3/day · mean ${text}/day`);
    assert.doesNotMatch(reading, /mean 0\/day/);
  }
  assert.equal(landingRateReading(landingRate([T1, T2], [0.5, 0.14], 1440, 1)), 'now 0.14/day · mean 1/day');
});

test('landingRateReading: a rate serving no usable window mean states none', () => {
  for (const mean of [null, NaN, '0.5']) {
    assert.equal(
      landingRateReading(landingRate([T1, T2], [2, 3], 1440, mean)), `now 3/day · mean ${EM_DASH}`,
      String(mean),
    );
  }
  const { window_mean_per_day: _dropped, ...unmeaned } = landingRate([T1, T2], [2, 3]);
  assert.equal(landingRateReading(unmeaned), `now 3/day · mean ${EM_DASH}`);
});

// ── queuedSince: when a queued row joined, from the probe instant and its age ─

test('queuedSince: the probe instant minus the row\'s age', () => {
  const entry = entryWith(inQueue('fresh', 1));
  assert.equal(queuedSince(entry, { task_id: '7', age_secs: 90 }), '2026-10-01T11:58:58.000Z');
  assert.equal(queuedSince(entry, { task_id: '7', age_secs: 0 }), '2026-10-01T12:00:28.000Z');
});

test('queuedSince: a row with no usable age has no enqueue instant — never "just now"', () => {
  const entry = entryWith(inQueue('fresh', 1));
  for (const age of [null, undefined, Number.NaN, -1]) {
    assert.equal(queuedSince(entry, { task_id: '7', age_secs: age }), null, String(age));
  }
});

test('queuedSince: with no probe instant there is nothing to subtract from', () => {
  const row = { task_id: '7', age_secs: 90 };
  assert.equal(queuedSince(entryWith(inQueue('unknown')), row), null);
  assert.equal(queuedSince({ active: [] }, row), null);
  assert.equal(queuedSince(null, row), null);
});

test('queuedSince: reads its inputs and alters neither', () => {
  const entry = entryWith(inQueue('fresh', 1));
  const row = { task_id: '7', age_secs: 90 };
  const pristine = structuredClone([entry, row]);

  queuedSince(entry, row);

  assert.deepEqual([entry, row], pristine);
});

// ── recentTotal / projectDepth / projectLandingRate / projectAttempts /
// projectChains, projectVerifyingNow: one project's served readings, stamped ─

for (const [field, reader, value] of [
  ['recent_total', recentTotal, 228],
  ['depth', projectDepth, depthSeries([T1, T2], [2, 0])],
  ['landing_rate', projectLandingRate, landingRate([T1, T2], [2, 1.5])],
  ['attempts', projectAttempts, attemptsValue({ done: 3, conflict: 1 }, timedLatency(900, 4))],
  ['chains', projectChains, DF_CHAINS],
  ['verifying_now', projectVerifyingNow, verifyingNowValue({
    verifies: [verifyRow({ ...FIXTURE_VERIFY, chain: chainOf({ ...FIXTURE_CHAIN, links: [chainLink('2', 'live')] }) })],
  })],
  ['verifies', projectVerifies, recentVerifiesValue({
    rows: [mergeVerifyRow()], cancelled: [verifyCancelRow()], voided: [verdictVoidRow()],
  })],
]) {
  test(`${field}: the served Datum, stamped with the /merge-queue receipt as a copy`, () => {
    const data = mqData({ a: { ...entryWith(inQueue('fresh', 0)), [field]: runsDbRead('fresh', value) } });
    const wire = data.MERGE_QUEUE.a[field];
    const pristine = structuredClone(wire);

    const served = reader(data, 'a');

    assert.equal(isDatum(served), true);
    assert.deepEqual(served.value, value);
    assert.equal(served.state, 'fresh');
    assert.equal(served._served_at, SERVED_AT);
    assert.equal(served._received_at, RECEIVED_AT);
    assert.notEqual(served, wire, 'the stamp must land on a copy');
    assert.deepEqual(wire, pristine, 'the wire datum was mutated');
  });

  test(`${field}: before the first /merge-queue payload, it is not yet fetched`, () => {
    const served = reader(mqData({}, null), 'a');
    assert.equal(served.state, 'unknown');
    assert.equal(served.reason, 'not yet fetched');
  });

  test(`${field}: a missing project or a missing Datum is a hole naming the project`, () => {
    const malformed = [
      ['an absent project', {}],
      ['an entry with no Datum', { hive: entryWith(inQueue('fresh', 0)) }],
      ['a bare value', { hive: { ...entryWith(inQueue('fresh', 0)), [field]: 0 } }],
    ];
    for (const [label, entries] of malformed) {
      const served = reader(mqData(entries), 'hive');
      assert.equal(served.state, 'unknown', label);
      assert.equal(served.value, null, label);
      assert.match(served.reason, /hive/, `${label}: the reason must name the project`);
    }
  });

  test(`${field}: an entry without the Datum names both the project and the field`, () => {
    const served = reader(mqData({ hive: entryWith(inQueue('fresh', 0)) }), 'hive');
    assert.equal(served.state, 'unknown');
    assert.equal(served.reason, `the /merge-queue entry for hive has no ${field} Datum`);
  });

  test(`${field}: an unread runs.db keeps the server's reason`, () => {
    const unread = runsDbRead('unknown');
    const served = reader(mqData({ a: { ...entryWith(inQueue('fresh', 0)), [field]: unread } }), 'a');
    assert.equal(served.state, 'unknown');
    assert.equal(served.reason, unread.reason);
  });
}

// ── recentTotal into the Recent-merges caption, as MergeTab wires it ────────

test('recentTotal: a window total that is a hole captions as unknown, never "of 0"', () => {
  const echo = Object.freeze({ requested: '24h', served: '24h', days: 1 });
  const holes = [
    ['an unread runs.db', { a: entryReading(runsDbRead('unknown')) }],
    ['an entry with no recent_total', { a: entryWith(inQueue('fresh', 0)) }],
  ];
  for (const [label, entries] of holes) {
    const total = recentTotal(mqData(entries), 'a');
    assert.equal(total.state, 'unknown', label);
    assert.equal(recentMergesCaption(0, total.value, echo), `showing 0 of ${EM_DASH} in 24h`, label);
  }
});

test('recentTotal: a measured window total captions as its count', () => {
  const echo = Object.freeze({ requested: '24h', served: '24h', days: 1 });
  const total = recentTotal(mqData({ a: entryReading(runsDbRead('fresh', 0)) }), 'a');
  assert.equal(recentMergesCaption(0, total.value, echo), 'showing 0 of 0 in 24h');
});

// ── The Deep chains card: one project's served chain summary, as text ─────
// Every deep figure is the served shared summary's own; these readers format
// it, and read only the histogram's chain_items 1 bucket themselves.

test('deepFailRateText: the served deep-fail rate as a whole percentage', () => {
  assert.equal(DF_CHAINS.deep_verifies, 138);
  assert.equal(DF_CHAINS.deep_failures, 86);
  assert.equal(deepFailRateText(DF_CHAINS), '62%');
});

test('deepFailRateText: a window with no deep verify has no rate — never 0%, never a dash', () => {
  for (const [label, chains] of [
    ['only single verifies', chainsValue({ 1: [3, 4] })],
    ['no verify at all', chainsValue({})],
  ]) {
    assert.equal(chains.deep_verifies, 0, label);
    assert.equal(deepFailRateText(chains), 'no deep chains', label);
  }
});

test('itemsPerDeepVerifyText: the served items landed per deep verify, to two decimals', () => {
  assert.equal(itemsPerDeepVerifyText(DF_CHAINS), '1.11');
  assert.equal(itemsPerDeepVerifyText(chainsValue({ 2: [1, 2] }, { landed: 3 })), '1.50');
});

test('itemsPerDeepVerifyText: a window with no deep verify has no ratio — never 0.00', () => {
  assert.equal(itemsPerDeepVerifyText(chainsValue({ 1: [3, 4] }, { landed: 0 })), 'no deep chains');
});

test('singleVerifyPassText: the chain_items 1 bucket\'s passed over total, to two decimals', () => {
  assert.equal(singleVerifyPassText(DF_CHAINS), '0.78');
});

test('singleVerifyPassText: a window with no single verify has no reference rate', () => {
  assert.equal(singleVerifyPassText(chainsValue({ 2: [1, 2] })), 'no single verifies');
  assert.equal(singleVerifyPassText(chainsValue({})), 'no single verifies');
});

test('itemsPerDeepVerifyHint: the landed items over the deep verifies behind the ratio', () => {
  assert.equal(itemsPerDeepVerifyHint(DF_CHAINS), '153/138');
  assert.equal(itemsPerDeepVerifyHint(chainsValue({ 2: [1, 2] }, { landed: 3 })), '3/2');
});

test('itemsPerDeepVerifyHint: a window with no deep verify has no ratio to explain', () => {
  for (const chains of [chainsValue({ 1: [3, 4] }, { landed: 0 }), chainsValue({})]) {
    assert.equal(itemsPerDeepVerifyText(chains), 'no deep chains');
    assert.equal(itemsPerDeepVerifyHint(chains), undefined);
  }
});

test('singleVerifyPassHint: the chain_items 1 bucket\'s passed over total behind the rate', () => {
  assert.equal(singleVerifyPassHint(DF_CHAINS), '237/304');
});

test('singleVerifyPassHint: a window with no single verify has no rate to explain', () => {
  // An empty chain_items 1 bucket is no single verify, for the hint as for the reading.
  for (const chains of [chainsValue({ 2: [1, 2] }), chainsValue({}), chainsValue({ 1: [0, 0], 2: [1, 2] })]) {
    assert.equal(singleVerifyPassText(chains), 'no single verifies');
    assert.equal(singleVerifyPassHint(chains), undefined);
  }
});

test('the chains readers format the served summary, never a threshold of their own', () => {
  // A served summary whose deep figures the histogram would not give: the
  // readers show the server's, so the deep threshold lives in one place.
  const served = { ...DF_CHAINS, deep_fail_rate: 0.25, items_landed_per_deep_verify: 2 };
  assert.equal(deepFailRateText(served), '25%');
  assert.equal(itemsPerDeepVerifyText(served), '2.00');
});

test('chainLengthRows: one row per served bucket, ascending, each stating its length and passes', () => {
  assert.deepEqual(chainLengthRows(DF_CHAINS), [
    { label: '1 item · 237 of 304 passed', passed: 237, failed: 67, total: 304 },
    { label: '2 items · 30 of 80 passed', passed: 30, failed: 50, total: 80 },
    { label: '3 items · 22 of 58 passed', passed: 22, failed: 36, total: 58 },
  ]);
  assert.deepEqual(chainLengthRows(chainsValue({})), []);
});

test('deepChainsCaption: a window with no deep verify says so, rather than captioning zeros', () => {
  assert.equal(deepChainsCaption(chainsValue({ 1: [3, 4] })), 'no deep chains in this window');
});

test('deepChainsCaption: names the rule behind items landed per deep verify', () => {
  const caption = deepChainsCaption(DF_CHAINS);
  // landed_via_chain is stamped on a chain's head and on each link, and the
  // denominator is every deep verify, the failed ones included.
  assert.match(caption, /heads and links/);
  assert.match(caption, /failed ones included/);
});

test('the chains readers read their input and alter none of it', () => {
  const chains = chainsValue(DF_HISTOGRAM, { landed: 153 });
  const pristine = structuredClone(chains);

  for (const reader of [
    deepFailRateText, itemsPerDeepVerifyText, itemsPerDeepVerifyHint,
    singleVerifyPassText, singleVerifyPassHint, chainLengthRows, deepChainsCaption,
  ]) {
    reader(chains);
  }

  assert.deepEqual(chains, pristine);
});

// ── attemptCount: how many attempts one window's outcome chart holds ──────

test('attemptCount: sums the outcome chart, every attempt counted once', () => {
  assert.equal(attemptCount(attemptsValue({ done: 3, conflict: 2, blocked: 1 })), 6);
});

test('attemptCount: a measured window with no attempts counts 0', () => {
  assert.equal(attemptCount(attemptsValue({})), 0);
});

// ── attemptsOver: the 'Merges (window)' tile ───────────────────────────────

const freshAttempts = outcomeCounts => runsDbRead('fresh', attemptsValue(outcomeCounts));

test('attemptsOver: sums every payload project\'s attempts, or only its scope\'s', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 3, conflict: 1 })),
    b: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 2 })),
  });

  const total = attemptsOver(data, null);

  assert.equal(total.state, 'fresh');
  assert.equal(total.value, 6);
  assert.equal(attemptsOver(data, ['b']).value, 2);
});

test('attemptsOver: a present-but-unread project makes the total a lower bound that names it', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 3 })),
    b: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')),
  });

  const total = attemptsOver(data, null);

  assert.equal(total.state, 'lower_bound');
  assert.equal(total.value, 3);
  assert.equal(datumView(total, { now: NOW }).text, `${LOWER_BOUND_PREFIX}3`);
  assert.match(total.reason, /\bb: /);
  assert.equal(totalHint(total), 'b unreadable');
});

test('attemptsOver: every in-scope project unread has no total', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')),
    b: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')),
  });

  assert.equal(attemptsOver(data, null).state, 'unknown');
});

test('attemptsOver: a stale part makes the total stale', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 3 })),
    b: entryWindow(runsDbRead('stale', depthSeries([], [])), runsDbRead('stale', attemptsValue({ done: 1 }))),
  });

  const total = attemptsOver(data, null);

  assert.equal(total.state, 'stale');
  assert.equal(total.value, 4);
  assert.match(total.reason, /\bb: /);
});

test('attemptsOver: before the first payload, the total is not yet fetched', () => {
  const total = attemptsOver(mqData({}, null), null);
  assert.equal(total.state, 'unknown');
  assert.equal(total.reason, 'not yet fetched');
});

test('attemptsOver: an unprobed project is still counted — its attempts come from its runs.db', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 3 })),
    c: { ...unprobedEntry('c'), depth: runsDbRead('fresh', depthSeries([], [])), attempts: freshAttempts({ done: 2 }) },
  });

  assert.equal(attemptsOver(data, null).value, 5);
});

// ── attemptsHistory: the 'Merges (window)' spark ───────────────────────────

test('attemptsHistory: one project is its own depth values', () => {
  const data = mqData({ a: entryWindow(runsDbRead('fresh', depthSeries([T1, T2, T3], [4, 0, 2])), freshAttempts({})) });
  assert.deepEqual(attemptsHistory(data, ['a']), [4, 0, 2]);
});

test('attemptsHistory: several projects sum per label over the union, a trimmed label counting 0', () => {
  // b's trim dropped its leading empty T1 bucket: every project's buckets are
  // epoch-aligned and end at the same bucket, so T1 is a 0 for b, not a miss.
  const data = mqData({
    b: entryWindow(runsDbRead('fresh', depthSeries([T2, T3], [1, 5])), freshAttempts({})),
    a: entryWindow(runsDbRead('fresh', depthSeries([T1, T2, T3], [4, 3, 2])), freshAttempts({})),
  });

  assert.deepEqual(attemptsHistory(data, ['a', 'b']), [4, 4, 7]);
  assert.deepEqual(attemptsHistory(data, null), [4, 4, 7]);
});

test('attemptsHistory: a project in scope whose depth is unread or absent draws no spark at all', () => {
  // Summing the others alone would draw a dip that never happened.
  const readable = entryWindow(runsDbRead('fresh', depthSeries([T1, T2], [4, 3])), freshAttempts({}));
  const holes = [
    ['an unread depth', { a: readable, b: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')) }],
    ['an entry with no depth', { a: readable, b: entryWith(inQueue('fresh', 0)) }],
    ['an absent project', { a: readable }],
  ];
  for (const [label, entries] of holes) {
    assert.deepEqual(attemptsHistory(mqData(entries), ['a', 'b']), [], label);
  }
});

// ── worstP95Over: the 'p95 latency · worst project' tile ───────────────────

const timedWindow = (p95, withDuration) => entryWindow(
  runsDbRead('fresh', depthSeries([], [])),
  runsDbRead('fresh', attemptsValue({ done: withDuration }, timedLatency(p95, withDuration))),
);

test('worstP95Over: the worst p95 over the timed projects in scope, and how many were timed', () => {
  const data = mqData({
    a: timedWindow(900, 3),
    b: timedWindow(4200, 2),
    c: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 2 })),
  });

  const worst = worstP95Over(data, null);

  assert.equal(worst.state, 'fresh');
  assert.deepEqual(worst.value, { p95_ms: 4200, timed_projects: 2 });
  assert.deepEqual(worstP95Over(data, ['a', 'c']).value, { p95_ms: 900, timed_projects: 1 });
});

test('worstP95Over: a hole in any project makes the worst readable p95 a lower bound naming it', () => {
  const data = mqData({ a: timedWindow(900, 3), b: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')) });

  const worst = worstP95Over(data, null);

  assert.equal(worst.state, 'lower_bound');
  assert.deepEqual(worst.value, { p95_ms: 900, timed_projects: 1 });
  assert.equal(datumView(worst, { now: NOW, format: v => String(v.p95_ms) }).text, `${LOWER_BOUND_PREFIX}900`);
  assert.match(worst.reason, /\bb: /);
  assert.deepEqual(missingParts(worst), ['b']);
});

test('worstP95Over: a lower bound whose readable projects have no timed merge is unknown, still naming the hole', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 2 })),
    b: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')),
  });

  const worst = worstP95Over(data, null);

  assert.equal(worst.state, 'unknown');
  assert.match(worst.reason, /no timed merges in this window/);
  assert.match(worst.reason, /\bb: /);
});

test('worstP95Over: no timed project in scope has no worst centile to show', () => {
  const data = mqData({ a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 2 })) });

  const worst = worstP95Over(data, null);

  assert.equal(worst.state, 'unknown');
  assert.equal(worst.reason, 'no timed merges in this window');
});

test('worstP95Over: before the first payload, it is not yet fetched', () => {
  const worst = worstP95Over(mqData({}, null), null);
  assert.equal(worst.state, 'unknown');
  assert.equal(worst.reason, 'not yet fetched');
});

// ── Rule 1: a project with no runs.db file is outside every runs.db total ──

test('the runs.db totals leave out a project with no runs.db file — never a lower bound over it', () => {
  const measured = {
    a: timedWindow(900, 3),
    b: timedWindow(4200, 2),
  };
  const without = mqData(measured);
  const withAbsent = mqData({ ...measured, gone: noRunsDbEntry() });

  for (const total of [attemptsOver, worstP95Over]) {
    const expected = total(without, null);
    const actual = total(withAbsent, null);
    assert.equal(actual.state, expected.state, total.name);
    assert.deepEqual(actual.value, expected.value, total.name);
    assert.notEqual(actual.state, 'lower_bound', total.name);
    assert.deepEqual(missingParts(actual), [], total.name);
    assert.deepEqual(total(withAbsent, ['a', 'gone']).value, total(without, ['a']).value, total.name);
  }
});

test('attemptsHistory: a project with no runs.db file is outside the spark', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([T1, T2], [4, 3])), freshAttempts({})),
    gone: noRunsDbEntry(),
  });

  assert.deepEqual(attemptsHistory(data, null), [4, 3]);
  assert.deepEqual(attemptsHistory(data, ['a', 'gone']), [4, 3]);
});

test('attemptsOver: a scope of only projects with no runs.db file has no total, and says why', () => {
  const total = attemptsOver(mqData({ gone: noRunsDbEntry(), lost: noRunsDbEntry() }), null);

  assert.equal(total.state, 'unknown');
  assert.match(total.reason, /runs\.db/);
});

// ── totalHint: the tile hint naming what a lower-bound total could not read ─

test('totalHint: a lower-bound total appends the unreadable projects to what it covered', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 3 })),
    b: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')),
  });

  assert.equal(totalHint(attemptsOver(data, null), '2 projects'), '2 projects · b unreadable');
});

test('totalHint: several unreadable projects are joined in scope order', () => {
  const data = mqData({
    a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 3 })),
    b: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')),
    c: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')),
  });

  assert.equal(totalHint(attemptsOver(data, null)), 'b, c unreadable');
});

test('totalHint: a total missing nothing hints only what it covered, or nothing', () => {
  const fresh = attemptsOver(
    mqData({ a: entryWindow(runsDbRead('fresh', depthSeries([], [])), freshAttempts({ done: 3 })) }),
    null,
  );
  const unknown = attemptsOver(mqData({ a: entryWindow(runsDbRead('unknown'), runsDbRead('unknown')) }), null);

  assert.equal(totalHint(fresh, 'x'), 'x');
  assert.equal(totalHint(fresh), undefined);
  assert.equal(totalHint(unknown), undefined);
});

// ── verifying_now: the live "Verifying now" reading ─────────────────────────

test('projectVerifyingNow: an unknown reading keeps the probe\'s reason', () => {
  const unknown = runsDbRead('unknown', null, { reason: PREDATES });

  const served = projectVerifyingNow(mqData({ a: { ...entryWith(inQueue('fresh', 0)), verifying_now: unknown } }), 'a');

  assert.equal(served.state, 'unknown');
  assert.equal(served.reason, PREDATES);
});

test('verifyingNowReading: an idle lane reads nothing verifying', () => {
  assert.equal(verifyingNowReading(verifyingNowValue()), 'nothing verifying');
});

test('verifyingNowReading: counts the verifies in flight', () => {
  const verifies = [verifyRow(FIXTURE_VERIFY), verifyRow({ ...FIXTURE_VERIFY, taskId: '2' })];

  assert.equal(verifyingNowReading(verifyingNowValue({ verifies })), '2 verifying');
});

test('verifyingNowReading: names a reservation held without a verify', () => {
  const held = chainOf({ ...FIXTURE_CHAIN, ownerTaskId: '9', links: [chainLink('10', 'live')] });
  const value = verifyingNowValue({ verifies: [verifyRow(FIXTURE_VERIFY)], held: [held] });

  assert.equal(verifyingNowReading(value), '1 verifying · 1 held without a verify');
});

test('verifyingNowReading: a held reservation alone is not "nothing verifying"', () => {
  const reading = verifyingNowReading(verifyingNowValue({ held: [chainOf({ ...FIXTURE_CHAIN, ownerTaskId: '9' })] }));

  assert.notEqual(reading, 'nothing verifying');
  assert.equal(reading, '0 verifying · 1 held without a verify');
});

test('verifyRows: an unknown Datum has no rows', () => {
  assert.deepEqual(verifyRows(runsDbRead('unknown', null, { reason: PREDATES })), []);
});

test('verifyRows: one row per verify in served order, each fact as the panel shows it', () => {
  const datum = verifyingDatum(verifyingNowValue({ verifies: [
    verifyRow({
      ...FIXTURE_VERIFY,
      chain: chainOf({ ...FIXTURE_CHAIN, links: [chainLink('10621', 'live'), chainLink('30003', 'no_live_request')] }),
    }),
    verifyRow({ ...FIXTURE_VERIFY, taskId: '777', kind: 'dispatching', host: null, baseMainSha: null }),
  ] }));

  const rows = verifyRows(datum);

  assert.deepEqual(rows.map(row => row.taskId), ['14669', '777']);
  const [chained, dispatching] = rows;
  assert.equal(chained.kind, 'verify');
  assert.equal(chained.hostText, 'verify-trial');
  assert.equal(chained.ageText, '5m');
  assert.equal(chained.deadlineAt, VERIFY_DEADLINE);
  assert.equal(chained.baseText, BASE_SHA.slice(0, 7));
  assert.equal(chained.chainText, 'tip d8e5804 · hold 1.9h left');
  assert.deepEqual(chained.links.map(view => view.taskId), ['10621', '30003']);
  assert.deepEqual(chained.links.map(view => view.text), ['', '⚠ no live request (cancelled while chained)']);
  assert.equal(dispatching.kind, 'dispatching');
  assert.equal(dispatching.hostText, 'host —, dispatching');
  assert.equal(dispatching.baseText, EM_DASH);
  assert.equal(dispatching.chainText, '');
  assert.deepEqual(dispatching.links, []);
});

test('verifyRows: a chain with no tip yet is building; a tip with no hold names only the tip', () => {
  const datum = verifyingDatum(verifyingNowValue({ verifies: [
    verifyRow({ ...FIXTURE_VERIFY, chain: chainOf({ ...FIXTURE_CHAIN, tip: null, secondsLeft: null }) }),
    verifyRow({ ...FIXTURE_VERIFY, taskId: '2', chain: chainOf({ ...FIXTURE_CHAIN, ownerTaskId: '2', secondsLeft: null }) }),
    verifyRow({ ...FIXTURE_VERIFY, taskId: '3', chain: chainOf({ ...FIXTURE_CHAIN, ownerTaskId: '3', secondsLeft: 42 }) }),
  ] }));

  assert.deepEqual(verifyRows(datum).map(row => row.chainText), [
    'building', 'tip d8e5804', 'tip d8e5804 · hold 42s left',
  ]);
});

test('verifyRows: the age is measured against the reading\'s own instant, not the browser clock', () => {
  const ages = [
    [PROBED_AT, '0s'],
    ['2026-10-01T12:00:00+00:00', '28s'],
    ['2026-10-01T09:00:28+00:00', '3.0h'],
  ].map(([startedAt]) => verifyRows(verifyingDatum(verifyingNowValue({
    verifies: [verifyRow({ ...FIXTURE_VERIFY, startedAt })],
  })))[0].ageText);

  assert.deepEqual(ages, ['0s', '28s', '3.0h']);
});

test('verifyRows: an unreadable start, or one after the reading, has no age', () => {
  for (const startedAt of ['not a time', '2026-10-01T12:00:29+00:00']) {
    const datum = verifyingDatum(verifyingNowValue({ verifies: [verifyRow({ ...FIXTURE_VERIFY, startedAt })] }));
    assert.equal(verifyRows(datum)[0].ageText, EM_DASH, startedAt);
  }
});

test('heldRows: one row per reservation held without a verify; none for an unknown Datum', () => {
  const held = chainOf({
    ...FIXTURE_CHAIN, ownerTaskId: '9', tip: null,
    links: [chainLink('10', 'no_live_request'), chainLink('11', 'live')],
  });
  const datum = verifyingDatum(verifyingNowValue({ held: [held] }));

  const rows = heldRows(datum);

  assert.equal(rows.length, 1);
  assert.equal(rows[0].ownerTaskId, '9');
  assert.equal(rows[0].chainText, 'building');
  assert.deepEqual(rows[0].links.map(view => [view.taskId, view.text]), [
    ['10', '⚠ no live request (cancelled while chained)'], ['11', ''],
  ]);
  assert.deepEqual(heldRows(runsDbRead('unknown', null, { reason: PREDATES })), []);
});

test('durationText: MergeTab\'s one age style — whole seconds, whole minutes, then tenths of an hour', () => {
  assert.deepEqual(
    [0, 42, 59.4, 60, 300, 3600, 6948.03].map(durationText),
    ['0s', '42s', '59s', '1m', '5m', '1.0h', '1.9h'],
  );
});

test('linkView: a live link has no flag; the two flagged links say why and state the limit', () => {
  const live = linkView(chainLink('1', 'live'));
  const cancelled = linkView(chainLink('2', 'no_live_request'));
  const landing = linkView(chainLink('3', 'landing'));

  assert.deepEqual([live.taskId, live.text], ['1', '']);
  assert.equal(cancelled.text, '⚠ no live request (cancelled while chained)');
  assert.equal(landing.text, 'landing');
  for (const flagged of [cancelled, landing]) {
    assert.match(flagged.title, /task id/);
    assert.match(flagged.title, /duplicate live request/);
  }
  assert.equal(cancelled.title, landing.title, 'the limit is one statement');
});

test('linkView: an unrecognised flag renders verbatim, never blank', () => {
  assert.equal(linkView(chainLink('4', 'decided')).text, 'decided');
});

test('inFlightText: marks a queued task that a verify names, and no other', () => {
  const value = verifyingNowValue({ verifies: [verifyRow({ ...FIXTURE_VERIFY, taskId: '14669' })] });

  assert.equal(inFlightText(value, '14669'), 'in flight ↑');
  assert.equal(inFlightText(value, 14669), 'in flight ↑', 'a numeric id compares as its string');
  assert.equal(inFlightText(value, '10621'), '');
  assert.equal(inFlightText(verifyingNowValue(), '14669'), '');
});

test('the verifying_now readers read their input and alter none of it', () => {
  const value = verifyingNowValue({
    verifies: [verifyRow({ ...FIXTURE_VERIFY, chain: chainOf({ ...FIXTURE_CHAIN, links: [chainLink('1', 'live')] }) })],
    held: [chainOf({ ...FIXTURE_CHAIN, ownerTaskId: '9', links: [chainLink('10', 'landing')] })],
  });
  const datum = verifyingDatum(value);
  const pristine = structuredClone(datum);

  verifyingNowReading(value);
  verifyRows(datum);
  heldRows(datum);
  inFlightText(value, '1');

  assert.deepEqual(datum, pristine);
});

// ── verifies: the Recent verifies list ─────────────────────────────────────

function verifiesDatum(value) {
  return runsDbRead('fresh', value);
}

const UNREAD_VERIFIES = runsDbRead('unknown', null, {
  reason: 'the merge verifies could not be read from runs.db at /x/runs.db: OperationalError: boom',
});

test('verifiesReading: each list\'s window total', () => {
  const value = recentVerifiesValue({
    rows: [mergeVerifyRow()], total: 262, cancelled: [verifyCancelRow()], cancelledTotal: 4,
  });

  assert.equal(verifiesReading(value), '262 verifies · 4 cancelled · 0 voided');
});

test('verifyTableTotals: each list\'s rows shown over its window total; a hole has none', () => {
  const value = recentVerifiesValue({
    rows: [mergeVerifyRow(), mergeVerifyRow({ taskId: '2' })], total: 63,
    cancelled: [verifyCancelRow()], voided: [], voidedTotal: 0,
  });

  assert.deepEqual(verifyTableTotals(verifiesDatum(value)), {
    verifies: { shown: 2, total: 63 },
    cancelled: { shown: 1, total: 1 },
    voided: { shown: 0, total: 0 },
  });
  assert.equal(verifyTableTotals(UNREAD_VERIFIES), null);
});

test('recentVerifyRows: one display row per served row, in served order', () => {
  const datum = verifiesDatum(recentVerifiesValue({ rows: [
    mergeVerifyRow({
      taskId: '7', timestamp: T3, runner: 'verify-a', passed: false, durationMs: 600000,
      runnerReason: 'prefer_remote_free', baseRelation: 'stacked', chainItems: 3, deep: true,
      members: ['3', '1', '2'], chainId: 'chain-9',
    }),
    mergeVerifyRow({ taskId: '8', timestamp: T2, passed: true, durationMs: 42000 }),
  ] }));

  const [deep, single] = recentVerifyRows(datum);

  assert.deepEqual(deep, {
    taskId: '7', at: T3, runnerText: 'verify-a', outcomeText: 'failed', outcomeTone: 'bad',
    durationText: durationText(600), reasonText: 'prefer_remote_free', baseText: 'stacked',
    itemsText: '3', membersText: '3 · 1 · 2', chainIdText: 'chain-9',
  });
  assert.equal(single.taskId, '8');
  assert.equal(single.outcomeText, 'passed');
  assert.equal(single.outcomeTone, 'ok');
  assert.equal(single.durationText, durationText(42));
  assert.equal(single.membersText, '', 'a single verify has no chain to name');
});

test('recentVerifyRows: a key served null reads a dash, never blank', () => {
  const [row] = recentVerifyRows(verifiesDatum(recentVerifiesValue({ rows: [
    mergeVerifyRow({
      runner: null, passed: null, durationMs: null, runnerReason: null, baseRelation: null,
      chainItems: null, members: null, membersReading: 'before_9908', chainId: null,
    }),
  ] })));

  assert.equal(row.runnerText, EM_DASH);
  assert.equal(row.outcomeText, EM_DASH);
  assert.equal(row.outcomeTone, 'info');
  assert.equal(row.durationText, EM_DASH);
  assert.equal(row.reasonText, EM_DASH);
  assert.equal(row.baseText, EM_DASH);
  assert.equal(row.itemsText, EM_DASH);
  assert.equal(row.chainIdText, EM_DASH);
});

test('recentVerifyRows: a deep row without members says why, an unknown reading verbatim', () => {
  const deepWith = membersReading => mergeVerifyRow({ deep: true, chainItems: 2, members: null, membersReading });
  const rows = recentVerifyRows(verifiesDatum(recentVerifiesValue({ rows: [
    deepWith('before_9908'), deepWith('not_recorded'), deepWith('lost_in_transit'),
  ] })));

  assert.deepEqual(rows.map(row => row.membersText), [
    'members unknown (before 9908)', 'members not recorded', 'lost_in_transit',
  ]);
});

test('cancelledVerifyRows: each cancel as the panel shows it', () => {
  const datum = verifiesDatum(recentVerifiesValue({ cancelled: [
    verifyCancelRow({ taskId: '5', timestamp: T1, cause: 'cascade', elapsedMs: 120000, fraction: 0.42, host: 'verify-a' }),
    verifyCancelRow({ taskId: '6', cause: 'shutdown', elapsedMs: null, fraction: null, host: null }),
  ] }));

  const [full, bare] = cancelledVerifyRows(datum);

  assert.deepEqual(full, {
    taskId: '5', at: T1, causeText: 'cascade', elapsedText: durationText(120),
    fractionText: '42% of median', hostText: 'verify-a',
  });
  assert.equal(bare.causeText, 'shutdown');
  assert.equal(bare.elapsedText, EM_DASH);
  assert.equal(bare.fractionText, EM_DASH);
  assert.equal(bare.hostText, EM_DASH);
});

test('voidedVerdictRows: each voided verdict as the panel shows it', () => {
  const commit = 'b'.repeat(40);
  const datum = verifiesDatum(recentVerifiesValue({ voided: [
    verdictVoidRow({ taskId: '9', timestamp: T2, itemCommit: commit, killerSite: 'head_failed', verifyElapsedMs: 4000, chainId: 'chain-1' }),
    verdictVoidRow({ taskId: '10', itemCommit: null, killerSite: null }),
  ] }));

  const [full, bare] = voidedVerdictRows(datum);

  assert.deepEqual(full, {
    taskId: '9', at: T2, itemCommitText: commit.slice(0, 7), killerSiteText: 'head_failed',
    verifyElapsedText: durationText(4), chainIdText: 'chain-1',
  });
  assert.equal(bare.itemCommitText, EM_DASH);
  assert.equal(bare.killerSiteText, EM_DASH);
  assert.equal(bare.verifyElapsedText, EM_DASH);
  assert.equal(bare.chainIdText, EM_DASH);
});

test('the verifies row builders yield no rows for an unknown Datum', () => {
  assert.deepEqual(recentVerifyRows(UNREAD_VERIFIES), []);
  assert.deepEqual(cancelledVerifyRows(UNREAD_VERIFIES), []);
  assert.deepEqual(voidedVerdictRows(UNREAD_VERIFIES), []);
});

test('the verifies readers read their input and alter none of it', () => {
  const datum = verifiesDatum(recentVerifiesValue({
    rows: [mergeVerifyRow({ deep: true, chainItems: 2, members: ['2', '1'] })],
    cancelled: [verifyCancelRow()], voided: [verdictVoidRow()],
  }));
  const pristine = structuredClone(datum);

  verifiesReading(datum.value);
  verifyTableTotals(datum);
  recentVerifyRows(datum);
  cancelledVerifyRows(datum);
  voidedVerdictRows(datum);

  assert.deepEqual(datum, pristine);
});
