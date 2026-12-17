// MemoryTab's referent-declarations panel rendered in a jsdom window
// (dom_harness.mjs), task 3674. The bucket columns follow the SERVED sources
// list, and the head reading follows the project filter. Every expected value
// comes from calling the classic-script readers in memory_readings.js, never
// from source text.
//
// A separate file from jsx_render_memory.test.mjs, which holds the plan-route
// seams; each file pays the Babel compile once, in its own process.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { openWindow } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import { receiptsFor, wireDatum } from './wire_fixtures.mjs';

const PANEL_TITLE = 'Referent declarations · last 7d';
const EMPTY_SERIES = Object.freeze({ labels: [], values: [] });

// MEMORY_STATUS as redux_api.py::shape_memory serves it, holding only what
// MemoryTab reads.
const MEMORY_STATUS = Object.freeze({
  graphiti: { connected: true, node_count: 12, edge_count: 30, episode_count: 4, spark: EMPTY_SERIES },
  mem0: { connected: true, memory_count: 7, spark: EMPTY_SERIES },
  queue: {
    stats: wireDatum({ pending: 0, retry: 0, dead: 0, oldest_pending_age_seconds: null }),
    spark: EMPTY_SERIES,
  },
  plan_route: wireDatum(null, { as_of: null, state: 'unknown', reason: 'not this test', freshness_bound_seconds: 30 }),
  projects: {},
  uptime_seconds: 60,
  started_at: '2026-10-14T09:59:00+00:00',
});

const MEMORY_OPS = Object.freeze({
  labels: [], reads: [], writes: [], other: [], total: [], by_operation: [],
  totals: wireDatum({ reads: 0, writes: 0, other: 0, total: 0 }),
  newest_hour_total: wireDatum(0),
});

// A window whose vocabulary has a FIFTH source the client has never heard of:
// the panel must grow a column for it rather than drop its count.
const FIVE_SOURCE_WINDOW = Object.freeze({
  since: '2026-10-07T10:00:00+00:00',
  until: '2026-10-14T10:00:00+00:00',
  unit: 'writes',
  sources: ['declared', 'metadata', 'derived', 'none', 'inferred'],
  projects: [
    {
      project_id: 'reify',
      writes: { declared: 0, metadata: 0, derived: 0, none: 4, inferred: 2 },
      unrecorded: 0, recorded: 6, undeclared_fraction: 1, none_fraction: 0.6667,
    },
    {
      project_id: 'dark_factory',
      writes: { declared: 3, metadata: 0, derived: 1, none: 0, inferred: 5 },
      unrecorded: 1, recorded: 9, undeclared_fraction: 0.6667, none_fraction: 0,
    },
  ],
});

function referentPanel(container) {
  const title = [...container.querySelectorAll('.panel-head .title')]
    .find(el => el.textContent === PANEL_TITLE);
  assert.ok(title, `MemoryTab renders a panel titled ${PANEL_TITLE}`);
  return title.closest('.panel');
}

function mountReferentPanel(harness, projectFilter) {
  const { window } = harness;
  seedDashboardData(window, {
    MEMORY_STATUS,
    MEMORY_OPS,
    REFERENT_SOURCE_COUNTS: wireDatum(FIVE_SOURCE_WINDOW),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['MEMORY_STATUS', 'MEMORY_OPS', 'REFERENT_SOURCE_COUNTS']),
  });
  const { container } = harness.mount(window.DF_TABS.MemoryTab, { projectFilter, onNavigate: () => {} });
  return referentPanel(container);
}

test('tabs.jsx::MemoryTab heads one referent bucket column per SERVED source, in the served order', t => {
  const harness = openWindow(t);
  const panel = mountReferentPanel(harness, []);
  const { referentSourceCounts, referentSourceNames } = harness.window.DF_MEMORY_READINGS;
  const sources = referentSourceNames(referentSourceCounts(harness.window.DF_DATA));
  assert.deepEqual(sources, FIVE_SOURCE_WINDOW.sources);

  const headers = [...panel.querySelectorAll('thead th')].map(th => th.textContent);
  assert.deepEqual(headers.slice(1, 1 + sources.length), sources);
});

test('tabs.jsx::MemoryTab renders every served bucket count of a row, a fifth source included', t => {
  const harness = openWindow(t);
  const panel = mountReferentPanel(harness, []);
  const { referentSourceCounts, referentSourceRows } = harness.window.DF_MEMORY_READINGS;
  const rows = referentSourceRows(referentSourceCounts(harness.window.DF_DATA), []);

  const rendered = [...panel.querySelectorAll('tbody tr')];
  assert.equal(rendered.length, rows.length);
  rows.forEach((row, i) => {
    const cells = [...rendered[i].querySelectorAll('td')].map(td => td.textContent);
    assert.equal(cells[0], row.project_id);
    assert.deepEqual(
      cells.slice(1, 1 + row.buckets.length),
      row.buckets.map(([, count]) => count.toLocaleString()),
    );
  });
});

test('tabs.jsx::MemoryTab reads the referent head over the filtered projects only', t => {
  const harness = openWindow(t);
  const panel = mountReferentPanel(harness, ['reify']);
  const { referentWritesText } = harness.window.DF_MEMORY_READINGS;

  const head = panel.querySelector('.panel-head .meta').textContent;
  assert.equal(head, referentWritesText(FIVE_SOURCE_WINDOW, ['reify']));
  assert.notEqual(head, referentWritesText(FIVE_SOURCE_WINDOW, []));
  assert.equal(panel.querySelectorAll('tbody tr').length, 1);
});
