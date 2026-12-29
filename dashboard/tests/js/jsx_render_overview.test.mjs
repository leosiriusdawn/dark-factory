// OverviewTab's Host load card render seam (task 6987): a row for every key
// /api/load serves. Its Provider health strip (task 3328): the reading of
// COSTS.provider_health, with a sparkline of the per-bucket peak rate. The
// real .jsx renders in a jsdom window (dom_harness.mjs); every expected value
// comes from calling host_load_card.js::hostLoadRows or
// provider_health.js::providerHealthReading, never from source text.
//
// A separate file from jsx_render.test.mjs, which is past the 1,500-line
// ceiling; each file pays the Babel compile once, in its own process.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { isDeepStrictEqual } from 'node:util';

import {
  allowAsyncAct, chartRecorder, metaOf, oneByTestId, openWindow, own, panelTitled, settle, stubFetch,
} from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import { costsPayload, receiptsFor } from './wire_fixtures.mjs';

function served(current, sparkline) {
  return { current, sparkline, window_mean: null, window_max: null };
}

function loadResponse(body) {
  return { ok: true, status: 200, json: async () => body };
}

async function mountOverview(t, answers) {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  stubFetch(window, answers);
  const { container } = harness.mount(window.DF_OVERVIEW.OverviewTab, { paused: false });
  await settle(window);
  return { window, container };
}

function hostLoadPanel(container) {
  const panel = [...container.querySelectorAll('.panel')]
    .find(candidate => candidate.querySelector('.panel-head .title')?.textContent === 'Host load');
  assert.ok(panel, 'OverviewTab renders a panel titled "Host load"');
  return panel;
}

function renderedRows(panel) {
  return [...panel.querySelectorAll('tbody tr')]
    .map(row => [...row.querySelectorAll('td')].slice(0, 2).map(cell => cell.textContent));
}

test("tab_overview.jsx::HostLoadCard renders a row for every key /api/load serves, in hostLoadRows's words", async t => {
  const body = {
    psi_cpu_some_avg10: served(12.5, [1, 2]),
    fixture_unlabelled_metric: served(2.5, [2.5]),
    verify_scopes_live: served(null, []),
  };
  const { window, container } = await mountOverview(t, { '/api/load': loadResponse(body) });

  const expected = window.DF_HOST_LOAD_CARD.hostLoadRows(body);
  assert.equal(
    expected.find(row => row.key === 'fixture_unlabelled_metric').label,
    'fixture_unlabelled_metric',
    'precondition: the fixture exercises the fallback for an unlabelled key',
  );
  // Array.from builds the pairs in this realm; the window's arrays have its own Array.prototype.
  assert.deepEqual(renderedRows(hostLoadPanel(container)), Array.from(expected, row => [row.label, row.text]));
});

test('tab_overview.jsx::HostLoadCard renders no metric row until /api/load answers, and says so', async t => {
  const { container } = await mountOverview(t, {});

  const panel = hostLoadPanel(container);
  assert.deepEqual(renderedRows(panel), []);
  assert.ok(panel.textContent.includes('no load data'), panel.textContent);
});

// The Overview over a seeded COSTS payload, recording every Sparkline render.
async function mountOverviewWithCosts(t, costs) {
  const { seen, beforeScripts } = chartRecorder(['Sparkline']);
  const harness = openWindow(t, { beforeScripts });
  const { window } = harness;
  allowAsyncAct(window);
  stubFetch(window, {});
  seedDashboardData(window, { __receipt: receiptsFor(window.DF_DATA_LOADER, ['COSTS']), COSTS: costs });
  const { container } = harness.mount(window.DF_OVERVIEW.OverviewTab, { paused: false });
  await settle(window);
  return { window, container, seen };
}

const PROVIDER_HEALTH_TITLE = 'Provider health · 5xx';

test("tab_overview.jsx::ProviderHealthStrip renders providerHealthReading's tone, text and sparkline", async t => {
  const costs = costsPayload({
    providerHealth: { failures: [0, 2, 5], peakRate: [null, 0.25, 0.75], degraded: [false, true, true] },
  });
  const { window, container, seen } = await mountOverviewWithCosts(t, costs);

  const expected = window.DF_PROVIDER_HEALTH.providerHealthReading(window.DF_DATA.COSTS.provider_health);
  assert.equal(expected.tone, 'bad', 'precondition: the fixture ends in a degraded bucket');
  const panel = panelTitled(container, PROVIDER_HEALTH_TITLE);
  assert.equal(metaOf(panel).textContent, 'last 24h · 10-min buckets');
  const strip = oneByTestId(panel, 'provider-health-strip');
  assert.ok(strip.textContent.includes(expected.text), strip.textContent);
  assert.ok(strip.querySelector(`.dot.${expected.tone}`), 'the strip shows a dot in the reading\'s tone');
  assert.equal(strip.querySelector(`.badge.${expected.tone}`)?.textContent, expected.tone);
  assert.ok(strip.querySelector('svg path'), 'the strip draws its sparkline');
  assert.ok(
    seen.Sparkline.some(props => isDeepStrictEqual(own(props.values || []), own(expected.sparkline))),
    'a Sparkline draws the reading\'s per-bucket peak rates',
  );
});

test('tab_overview.jsx::ProviderHealthStrip says so when COSTS serves no provider-health series', async t => {
  const { window, container } = await mountOverviewWithCosts(t, costsPayload());

  assert.equal(window.DF_DATA.COSTS.provider_health, null, 'precondition: the payload serves the unread null');
  const expected = window.DF_PROVIDER_HEALTH.providerHealthReading(null);
  assert.equal(expected.text, 'no provider-health data');
  const strip = oneByTestId(panelTitled(container, PROVIDER_HEALTH_TITLE), 'provider-health-strip');
  assert.ok(strip.textContent.includes(expected.text), strip.textContent);
  assert.equal(strip.querySelector('svg'), null, 'an unread series draws no sparkline');
});

test('tab_overview.jsx::ProviderHealthStrip on a cold client reads no provider-health data', async t => {
  const { window, container } = await mountOverview(t, {});

  const expected = window.DF_PROVIDER_HEALTH.providerHealthReading(window.DF_DATA.COSTS.provider_health);
  assert.equal(expected.tone, 'unknown');
  const strip = oneByTestId(panelTitled(container, PROVIDER_HEALTH_TITLE), 'provider-health-strip');
  assert.ok(strip.textContent.includes(expected.text), strip.textContent);
  assert.ok(strip.querySelector('.status-dot.idle'), 'the unread strip draws the neutral idle dot');
  assert.equal(strip.querySelector('.badge.muted')?.textContent, 'unknown');
});
