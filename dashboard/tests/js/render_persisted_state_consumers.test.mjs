// Every consumer of persisted_state.js keeps its UI preferences through that
// module's policy, rendered in a jsdom window (dom_harness.mjs): a key exists
// only while its value differs from its default, a stored value seeds the next
// mount, and a write the browser refuses still applies on screen and is
// reported on console.warn rather than swallowed. The policy itself is
// persisted_state.test.mjs's; tab_tasks.jsx's arms are jsx_render.test.mjs's
// "Decision 8". This file covers the other four consumers (tab_escalations.jsx,
// tab_escalation_analytics.jsx, tabs.jsx and tab_memory_evals.jsx), one
// preference each at a time, and replaced the source-text module
// test_persisted_state_consumers.py.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { click, fillStorageToQuota, openWindow, storedKeys } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import {
  escalationAnalytics,
  escalationRow,
  escalationsPayload,
  memoryEvalCard,
  memoryEvalsPayload,
  orchestratorRow,
  projectRow,
  receiptsFor,
  taskCensus,
  tasksSnapshotEntry,
} from './wire_fixtures.mjs';

const PA = 'pa';
const EVAL_ID = 'e1-retrieval-health';

function seed(window, patch) {
  seedDashboardData(window, { __receipt: receiptsFor(window.DF_DATA_LOADER, Object.keys(patch)), ...patch });
}

function buttonReading(container, text) {
  const found = [...container.querySelectorAll('button')].filter(button => button.textContent === text);
  assert.equal(found.length, 1, `expected exactly one "${text}" button, found ${found.length}`);
  return found[0];
}

function groupHead(container) {
  const heads = container.querySelectorAll('.proj-head');
  assert.equal(heads.length, 1, `expected one group, found ${heads.length}`);
  return heads[0];
}

// A ProjectGroup fold: one header click folds a group that starts open.
const fold = {
  change: (window, container) => click(window, groupHead(container)),
  changed: container => groupHead(container).dataset.open === 'false',
};

// A chip or segment button that reads `on` once chosen; `back` restores the default.
function choice(label, back = label) {
  return {
    change: (window, container) => click(window, buttonReading(container, label)),
    changeBack: (window, container) => click(window, buttonReading(container, back)),
    changed: container => buttonReading(container, label).classList.contains('on'),
  };
}

// The provenance <details> of the one eval card. React's onToggle listens for
// the element's own toggle event.
function provenance(container) {
  const details = container.querySelectorAll('details');
  assert.equal(details.length, 1, `expected one provenance disclosure, found ${details.length}`);
  return details[0];
}

function setProvenance(window, container, open) {
  const details = provenance(container);
  window.React.act(() => {
    details.open = open;
    details.dispatchEvent(new window.Event('toggle'));
  });
}

const CONSUMERS = [
  {
    consumer: 'tab_escalations.jsx',
    keys: ['df.esc.sort', 'df.esc.filter', 'df.open.esc'],
    mount(harness) {
      const row = escalationRow({ id: 'esc-1', taskId: '1', summary: 's', project: PA });
      seed(harness.window, { ESCALATIONS: escalationsPayload([{ project: PA, rows: [row] }]) });
      return harness.mount(harness.window.DF_TABS.EscalationsTab, { projectFilter: [] });
    },
    preferences: [
      { key: 'df.esc.filter', what: 'a status chip', ...choice('resolved') },
      { key: 'df.open.esc', what: 'a group fold', ...fold },
    ],
  },
  {
    consumer: 'tab_escalation_analytics.jsx',
    keys: ['df.escanalytics.window', 'df.open.escanalytics'],
    mount(harness) {
      seed(harness.window, { ESCALATION_ANALYTICS: escalationAnalytics([{ project: PA }]) });
      return harness.mount(harness.window.DF_TABS.EscalationAnalyticsTab, { projectFilter: [] });
    },
    preferences: [
      { key: 'df.escanalytics.window', what: 'the window toggle', ...choice('7d', '28d') },
      { key: 'df.open.escanalytics', what: 'a group fold', ...fold },
    ],
  },
  {
    consumer: 'tabs.jsx',
    keys: ['df.open.orch', 'df.orch.views'],
    mount(harness) {
      const { window } = harness;
      seed(window, {
        ORCHESTRATORS: [orchestratorRow({ pid: 1, project: PA, running: true })],
        PROJECTS: [projectRow(PA)],
        TASKS_SNAPSHOT: { [PA]: tasksSnapshotEntry([], taskCensus({}, window.DF_TASK_VOCAB)) },
      });
      return harness.mount(window.DF_TABS.OrchTab, { projectFilter: [], search: '' });
    },
    preferences: [{ key: 'df.open.orch', what: "OrchTab's group fold", ...fold }],
  },
  {
    consumer: 'tab_memory_evals.jsx',
    keys: [`df.memevals.prov.${EVAL_ID}`],
    mount(harness) {
      const card = { ...memoryEvalCard(EVAL_ID, []), limits: { alpha: 0.05, run_stamp: '20261014T090000Z' } };
      seed(harness.window, { MEMORY_EVALS: memoryEvalsPayload({ evals: [card] }) });
      return harness.mount(harness.window.DF_MEMORY_EVALS.MemoryEvalsSection, { onNavigate: () => {} });
    },
    preferences: [{
      key: `df.memevals.prov.${EVAL_ID}`,
      what: 'the limits-provenance disclosure',
      change: (window, container) => setProvenance(window, container, true),
      changeBack: (window, container) => setProvenance(window, container, false),
      changed: container => provenance(container).open,
    }],
  },
];

for (const { consumer, keys, mount } of CONSUMERS) {
  test(`${consumer} stores none of its preferences while each is at its default`, t => {
    const harness = openWindow(t);
    mount(harness);
    const stored = storedKeys(harness.window);
    assert.deepEqual(keys.filter(key => stored.includes(key)), []);
  });
}

for (const { consumer, mount, preferences } of CONSUMERS) {
  for (const { key, what, change, changeBack = change, changed } of preferences) {
    test(`${consumer} stores ${what} under '${key}', seeds the next mount with it, and removes the key when changed back`, t => {
      const harness = openWindow(t);
      const { window } = harness;
      const first = mount(harness);
      assert.ok(!changed(first.container), `precondition: ${what} starts at its default`);
      change(window, first.container);
      assert.ok(changed(first.container), `${what} did not change on screen`);
      assert.ok(storedKeys(window).includes(key), `the change was not stored under '${key}'`);
      first.unmount();

      const { container } = mount(harness);
      assert.ok(changed(container), `the stored value did not seed the next mount`);
      changeBack(window, container);
      assert.ok(!changed(container), `${what} did not change back`);
      assert.ok(!storedKeys(window).includes(key), `back at its default, yet '${key}' is still stored`);
    });

    test(`${consumer} reports ${what} it cannot store on console.warn, and the change still applies`, t => {
      const harness = openWindow(t);
      const { window } = harness;
      const refusal = fillStorageToQuota(window.localStorage);
      assert.equal(refusal?.name, 'QuotaExceededError', 'the fill did not reach the storage quota');
      const warnings = [];
      window.console.warn = (...args) => warnings.push(args);

      const { container } = mount(harness);
      change(window, container);
      assert.ok(changed(container), `${what} did not change on screen`);
      assert.ok(
        warnings.some(([message, error]) => String(message).includes(key) && error?.name === 'QuotaExceededError'),
        `no console.warn named '${key}' with its QuotaExceededError: ${JSON.stringify(warnings.map(([message]) => String(message)))}`,
      );
    });
  }
}
