// Each served classic module binds the function its browser global carries.
//
// Replaces the Python served-body substring checks (`'<name>' in resp.text`)
// that test_tab_tasks_deferral.py, test_tab_tasks_invariant_chip.py,
// test_tab_tasks_offline_banner.py and test_index_html.py ran over these four
// routes (S22 D14 Scope). A substring of a body says the text is there; this
// says the file index.html tags runs and binds the function its consumer
// reads.
//
// The bundle loads once, every classic script in index.html's document order
// in ONE shared context, as the browser runs them: deferral_cell.js
// destructures window.DF_ENDPOINT_STALENESS at load, so an isolated load of
// it would throw.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { loadClassicScripts } from './_served_bundle.mjs';

const SERVED_MODULE_FUNCTIONS = [
  { src: 'deferral_cell.js', global: 'DF_DEFERRAL_CELL', name: 'deferralCellState' },
  { src: 'invariant_chip.js', global: 'DF_INVARIANT_CHIP', name: 'invariantChipFor' },
  { src: 'tasks_offline_banner.js', global: 'DF_TASKS_OFFLINE_BANNER', name: 'tasksBannerNotices' },
  { src: 'scheduler_heatmap_bounds.js', global: 'DF_SCHED_HEATMAP_BOUNDS', name: 'boundHeatmapAxes' },
];

const { ctx, srcs, failures } = loadClassicScripts();

for (const { src, global, name } of SERVED_MODULE_FUNCTIONS) {
  test(`${src} binds window.${global}.${name}`, () => {
    assert.ok(srcs.includes(src), `${src} is not tagged as a classic script in index.html: ${srcs.join(', ')}`);
    const failed = failures.find(failure => failure.src === src);
    assert.equal(
      failed,
      undefined,
      `${src} threw while loading in the shared classic scope: ` +
        `${failed?.err.constructor.name}: ${failed?.err.message}`,
    );
    assert.equal(
      typeof ctx.window[global]?.[name],
      'function',
      `${src} loaded, but window.${global}.${name} is not a function`,
    );
  });
}
