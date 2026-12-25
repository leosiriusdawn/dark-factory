// The scheduler's pinned-tier badge (task 9939) reaches the DOM on both
// surfaces that draw it: the heatmap row (scheduler_heatmap.jsx::SchedulerHeatmap)
// and the drawer header (scheduler_drawer.jsx::SchedulerDrawer). Each expected
// label and title comes from scheduler_heatmap.jsx::pinnedTierBadge itself, so
// the two surfaces are held to one badge. Rendered on the jsdom page
// dom_harness.mjs builds; auto-run by dashboard/tests/test_graph_layout_js.py's
// *.test.mjs glob.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { openWindow } from './_render_helpers.mjs';
import { schedulerModule } from './wire_fixtures.mjs';

const PROJECT = 'proj';
// Contended, so boundHeatmapAxes keeps the column and every row touching it.
const MODULE = { ...schedulerModule({ project: PROJECT, path: 'm.py' }), contention: 2 };

function row(taskId, fields) {
  return {
    project: PROJECT,
    task_id: taskId,
    lock_set: ['m.py'],
    declared_priority: 'low',
    priority_differs: true,
    pinned: false,
    reserve_now: false,
    pin_order: null,
    ...fields,
  };
}

const INHERITED = row('7', { effective_priority: 'pinned', pin_order: 3 });
const OWN = row('8', { effective_priority: 'pinned', pin_order: 1, pinned: true });
const BOOSTED = row('9', { effective_priority: 'high' });

function heatmapBadge(harness, task) {
  const { container } = harness.mount(harness.window.DF_SCHED_HEATMAP.SchedulerHeatmap, {
    rows: [task],
    modules: [MODULE],
    onRowClick() {},
    selectedTaskId: null,
  });
  const rows = [...container.querySelectorAll('tr.sched-row')];
  assert.equal(rows.length, 1, 'the heatmap must draw the one row, or its badge proves nothing');
  return rows[0].querySelector('.sched-badge.warn');
}

function drawerBadge(harness, task) {
  const { container } = harness.mount(harness.window.DF_SCHED_DRAWER.SchedulerDrawer, {
    task,
    modules: [MODULE],
    eventsForTask: null,
    allRows: [task],
    onClose() {},
    onSubmitOverride() {},
  });
  return container.querySelector('.sched-drawer-head .badge.warn');
}

test('pinnedTierBadge reads an inherited pin, an own pin and a plain boost apart', t => {
  const { pinnedTierBadge } = openWindow(t).window.DF_SCHED_HEATMAP;

  assert.deepEqual({ ...pinnedTierBadge(INHERITED) }, {
    label: 'pinned #3', title: 'Pinned tier, inherited from a pinned dependent',
  });
  assert.deepEqual({ ...pinnedTierBadge(OWN) }, { label: 'pinned #1', title: null });
  assert.equal(pinnedTierBadge(BOOSTED), null);
  assert.equal(pinnedTierBadge({ ...INHERITED, pin_order: null }), null, 'no pin order, no pinned-tier badge');
});

for (const [name, task] of [['an inherited pin', INHERITED], ['an own pin', OWN]]) {
  test(`the heatmap row and the drawer header draw the one pinned-tier badge for ${name}`, t => {
    const harness = openWindow(t);
    const { pinnedTierBadge } = harness.window.DF_SCHED_HEATMAP;
    const expected = pinnedTierBadge(task);

    const inRow = heatmapBadge(harness, task);
    const inDrawer = drawerBadge(harness, task);

    assert.ok(inRow, 'the heatmap row draws no effective-priority badge');
    assert.ok(inDrawer, 'the drawer header draws no effective-priority badge');
    assert.equal(inRow.textContent, expected.label);
    assert.equal(inDrawer.textContent, expected.label);
    if (expected.title) {
      assert.equal(inRow.getAttribute('title'), expected.title);
      assert.equal(inDrawer.getAttribute('title'), expected.title);
    } else {
      assert.notEqual(inRow.getAttribute('title'), pinnedTierBadge(INHERITED).title,
        'an own pin is not titled as inherited in the heatmap');
      assert.equal(inDrawer.getAttribute('title'), null, 'an own pin draws no inherited-pin title in the drawer');
    }
  });
}

test('a boosted row keeps its effective tier on both surfaces', t => {
  const harness = openWindow(t);

  assert.equal(heatmapBadge(harness, BOOSTED).textContent, '↑high');
  assert.equal(drawerBadge(harness, BOOSTED).textContent, 'high');
});
