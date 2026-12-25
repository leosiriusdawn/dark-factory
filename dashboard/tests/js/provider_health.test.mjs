// Module-contract tests for provider_health.js, the Overview's Provider health
// strip's reading of COSTS.provider_health: the api_error row stream that
// dashboard/src/dashboard/data/provider_health.py::read_api_error_series
// buckets (task 3328). The rows are written only on a 5xx, so no reading ever
// claims the provider is healthy. The JSX call site,
// tab_overview.jsx::ProviderHealthStrip, is render-tested in
// jsx_render_overview.test.mjs.
//
// Run via `node --test` (dashboard/tests/test_graph_layout_js.py's
// `**/*.test.mjs` glob auto-discovers this file). The module reads no window
// global, so it loads as a plain CommonJS default import with no window shim.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';

import providerHealth from '../../src/dashboard/static/redux/provider_health.js';
import { providerHealthSeries } from './wire_fixtures.mjs';

const { providerHealthReading } = providerHealth;

// A served series over `peakRate.length` buckets, oldest first. A bucket's
// failures default to one per recorded rate.
function series({ peakRate, failures = peakRate.map(rate => (rate == null ? 0 : 1)), degraded = peakRate.map(() => false) }) {
  return providerHealthSeries({ failures, peakRate, degraded });
}

const READINGS = {
  unread: null,
  quiet: series({ peakRate: [null, null, null] }),
  recovered: series({ peakRate: [0.25, 0.5, null], failures: [3, 4, 0], degraded: [false, true, false] }),
  degraded: series({ peakRate: [null, 0.25, 0.75], failures: [0, 2, 5], degraded: [false, true, true] }),
};

test('providerHealthReading: no series reads unknown, as no provider-health data', () => {
  for (const missing of [null, undefined]) {
    const reading = providerHealthReading(missing);
    assert.equal(reading.tone, 'unknown');
    assert.equal(reading.text, 'no provider-health data');
    assert.deepEqual(reading.sparkline, []);
  }
});

test('providerHealthReading: the unread reading draws the neutral idle dot and muted badge styles.css colours', () => {
  const reading = providerHealthReading(READINGS.unread);
  assert.equal(reading.dotClass, 'status-dot idle');
  assert.equal(reading.badgeClass, 'badge muted');
});

test('providerHealthReading: a read series draws the dot and badge in its own tone', () => {
  for (const name of ['quiet', 'recovered', 'degraded']) {
    const reading = providerHealthReading(READINGS[name]);
    assert.equal(reading.dotClass, `dot ${reading.tone}`, name);
    assert.equal(reading.badgeClass, `badge ${reading.tone}`, name);
  }
});

test('providerHealthReading: a span with no 5xx reads ok as none recorded, never as healthy', () => {
  const reading = providerHealthReading(READINGS.quiet);
  assert.equal(reading.tone, 'ok');
  assert.equal(reading.text, 'no 5xx recorded · 24h');
});

test('providerHealthReading: 5xx with the newest bucket not degraded reads warn, naming the count and the peak rate', () => {
  const reading = providerHealthReading(READINGS.recovered);
  assert.equal(reading.tone, 'warn');
  assert.ok(reading.text.includes('7 5xx'), reading.text);
  assert.ok(reading.text.includes('24h'), reading.text);
  assert.ok(reading.text.includes('peak 50%'), reading.text);
  assert.ok(!reading.text.includes('degraded'), reading.text);
});

test('providerHealthReading: a degraded newest bucket reads bad, as the gate degraded within that bucket', () => {
  const reading = providerHealthReading(READINGS.degraded);
  assert.equal(reading.tone, 'bad');
  assert.ok(reading.text.startsWith('gate degraded in the last 10 min · '), reading.text);
  assert.ok(reading.text.includes('7 5xx'), reading.text);
  assert.ok(reading.text.includes('peak 75%'), reading.text);
});

test('providerHealthReading: 5xx with no recorded rate names the count and no peak', () => {
  const reading = providerHealthReading(series({ peakRate: [null, null], failures: [0, 2] }));
  assert.equal(reading.tone, 'warn');
  assert.ok(reading.text.includes('2 5xx'), reading.text);
  assert.ok(!reading.text.includes('peak'), reading.text);
});

test('providerHealthReading: no reading claims the provider is healthy', () => {
  for (const [name, served] of Object.entries(READINGS)) {
    assert.ok(!/healthy/i.test(providerHealthReading(served).text), name);
  }
});

test('providerHealthReading: the sparkline is each bucket\'s peak rate as a percent, an empty bucket as 0', () => {
  assert.deepEqual(providerHealthReading(READINGS.degraded).sparkline, [0, 25, 75]);
  assert.deepEqual(providerHealthReading(READINGS.recovered).sparkline, [25, 50, 0]);
  assert.deepEqual(providerHealthReading(READINGS.quiet).sparkline, [0, 0, 0]);
});

test('provider_health.js assigns window.DF_PROVIDER_HEALTH to its module surface', () => {
  const win = {};
  globalThis.window = win;
  try {
    const require = createRequire(import.meta.url);
    const specifier = '../../src/dashboard/static/redux/provider_health.js';
    delete require.cache[require.resolve(specifier)];
    const api = require(specifier);
    assert.equal(win.DF_PROVIDER_HEALTH, api);
    assert.equal(win.DF_PROVIDER_HEALTH.providerHealthReading, api.providerHealthReading);
  } finally {
    delete globalThis.window;
  }
});
