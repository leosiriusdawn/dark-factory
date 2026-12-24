// Plumbing shared by the jsdom render suites (jsx_render.test.mjs,
// jsx_render_quality.test.mjs, jsx_render_memory.test.mjs,
// jsx_render_overview.test.mjs, jsx_render_task_deps.test.mjs,
// jsx_render_task_built_on.test.mjs,
// jsx_render_escalations.test.mjs, jsx_render_merge.test.mjs,
// render_app_shell.test.mjs, render_asset_skew.test.mjs,
// render_overview_orchestrators.test.mjs, render_escalation_tabs.test.mjs,
// render_escalation_analytics.test.mjs,
// render_persisted_state_consumers.test.mjs, render_memory_tabs.test.mjs,
// render_tasks_tab.test.mjs):
// opening a dashboard window that must stay console.error-free, or one whose
// contained throws the test checks itself; clicking, switching the page's tab
// from its rail, and finding a task's graph node, its Orchestrators-table row,
// its Tasks-tab detail pane and that pane's Module locks section; finding the
// one element carrying a data-testid, the one StatTile with a label and its
// spark line, the one panel with a title, the one button reading a text, the
// spans carrying a badge descriptor, a ProjectGroup by its label and its
// census pips, and a toolbar filter by its label; mounting the whole page on a
// seeded window; reading a colour back as the window's CSSOM serialises it;
// mounting a child inside a
// RenderFailureBoundary and reading render-failure notices; letting React's
// async act() run; answering on-demand fetches by url; making an endpoint
// stale through data.js's own refreshOne; checking that a script
// loaded at build time, or app.jsx at mountPage(), refuses to load without a
// global it reads; filtering a page's reports to its one tolerated warning;
// replacing a global, or functions on it, as it is assigned at load, and so
// recording every render of named DF_CHARTS components; and listing the keys
// in a window's storage, reading one stored value back, or filling storage to
// its quota.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';

import { REDUX_DIR } from './_served_bundle.mjs';
import { buildDashboardWindow } from './dom_harness.mjs';

// React reports a broken render (a missing key, an update outside act(), a bad
// prop) on console.error and renders on, so every test also asserts that
// nothing reached it, through the unmount.
export function openWindow(t, options) {
  const harness = buildDashboardWindow(options);
  t.after(() => {
    harness.close();
    assert.deepEqual(harness.consoleErrors, [], 'the window wrote to console.error');
  });
  return harness;
}

export function click(window, element) {
  window.React.act(() => element.dispatchEvent(new window.MouseEvent('click', { bubbles: true })));
}

// React 18's async act() ends with one MessageChannel task, which jsdom lacks;
// a window timer is the same macrotask hop.
export function allowAsyncAct(window) {
  window.MessageChannel = class {
    constructor() {
      this.port1 = { onmessage: null };
      this.port2 = { postMessage: () => window.setTimeout(() => this.port1.onmessage(), 0) };
    }
  };
}

export async function settle(window) {
  await window.React.act(async () => {
    await new Promise(resolve => window.setTimeout(resolve, 0));
  });
}

// Answers each url named in `answers` with its value (a fetch Response or a
// promise of one) and leaves every other fetch pending, as the harness's own
// stub does. Returns every url asked for, in order.
export function stubFetch(window, answers) {
  const asked = [];
  window.fetch = url => {
    asked.push(url);
    if (!Object.prototype.hasOwnProperty.call(answers, url)) return new Promise(() => {});
    return Promise.resolve(answers[url]);
  };
  return asked;
}

const HOUR_MS = 3_600_000;

// Fails one of `paths`' endpoints through data.js's own refreshOne until its
// streak reaches the staleness threshold, which publishes the genuine
// DF_DATA.__stale record. Returns that endpoint's path.
export async function makeStale(window, paths) {
  const loader = window.DF_DATA_LOADER;
  const [path] = paths;
  const [url, keySpecs] = Object.entries(loader.endpointsFor('24h')).find(([candidate]) => loader.pollKey(candidate) === path);
  const state = loader.createPollState();
  let now = Date.now();
  const deps = {
    fetchImpl: () => Promise.reject(new Error('down')),
    now: () => now,
    setTimeoutImpl: () => 0,
    clearTimeoutImpl: () => {},
  };
  for (let attempt = 0; attempt < window.DF_ENDPOINT_STALENESS.STALE_FAILURE_THRESHOLD; attempt++) {
    await loader.refreshOne(url, keySpecs, state, deps);
    now += HOUR_MS;
  }
  return path;
}

// React's development build reports every throw a boundary catches on
// console.error: jsdom's report of the replayed throw (its stack, or
// 'undefined' for a non-Error), then a note naming the boundary that caught
// it. So a test of a contained throw cannot assert an empty console. It
// asserts that every report is of a throw RenderFailureBoundary caught, and
// nothing else.
const CAUGHT_NOTE = 'using the error boundary you provided, ';
const UNCAUGHT_NOTE = 'Consider adding an error boundary';

export function assertReportsOnlyContainedThrows(consoleErrors) {
  const caughtNotes = consoleErrors.filter(entry => entry.includes(CAUGHT_NOTE));
  assert.ok(caughtNotes.length > 0, `no throw was reported as caught by a boundary: ${JSON.stringify(consoleErrors)}`);
  for (const note of caughtNotes) {
    assert.ok(note.includes(`${CAUGHT_NOTE}RenderFailureBoundary.`), `a boundary other than RenderFailureBoundary caught: ${note}`);
  }
  for (const entry of consoleErrors) {
    assert.ok(!entry.includes(UNCAUGHT_NOTE), `a throw escaped every boundary: ${entry}`);
    assert.ok(!entry.startsWith('Warning:'), `React warned beside the contained throw: ${entry}`);
  }
}

// Like openWindow, but the test asserts the window's reports itself.
export function openContainingWindow(t, options) {
  const harness = buildDashboardWindow(options);
  t.after(() => harness.close());
  return harness;
}

// A readSource that serves every file as the harness does, except that
// `script` first deletes window[global]: the global is withheld from exactly
// that one script, so a refusal to load is attributed to it.
export function withholding(script, global) {
  return src => {
    const source = fs.readFileSync(path.join(REDUX_DIR, src), 'utf8');
    return src === script ? `delete window.${global};\n${source}` : source;
  };
}

// A script that reads window[global] with no fallback fails the build, in
// that script, with a TypeError. Only for a script buildDashboardWindow loads:
// app.jsx runs in mountPage(), so its check deletes the global after the build.
// A window that did load is closed before the assertion fails, or its timers
// would keep the test process alive.
export function assertRefusesToLoad(script, global) {
  let thrown = null;
  try {
    buildDashboardWindow({ readSource: withholding(script, global) }).close();
  } catch (err) {
    thrown = err;
  }
  assert.ok(thrown, `${script} loaded without window.${global}: it must fail loudly rather than load on a fallback`);
  assert.ok(
    thrown instanceof Error && thrown.message.startsWith(`${script}:`) && thrown.message.includes('TypeError'),
    `the build must fail in ${script} with a TypeError: ${thrown}`,
  );
}

// A page (mountPage) lands one async App update outside act() after its work,
// so a page test tolerates exactly that React warning, and nothing else.
export const PAGE_ACT_WARNING = 'Warning: An update to %s inside a test was not wrapped in act(...)';

export function assertPageReports(consoleErrors) {
  assert.deepEqual(consoleErrors.filter(entry => !entry.startsWith(PAGE_ACT_WARNING)), []);
}

// app.jsx runs in mountPage(), after the build, so a page bootstrapped without
// window[global] is checked by deleting it then. The browser's Babel compiles
// each destructure to member reads, so the TypeError names the binding read
// off the missing module, not the module: the throw is identified by its
// frame in app.jsx instead.
export function assertPageRefusesToMount(t, global) {
  const harness = openContainingWindow(t);
  delete harness.window[global];

  assert.throws(
    () => harness.mountPage(),
    err => err instanceof harness.window.TypeError && err.stack.includes('app.jsx'),
    `a page bootstrapped without window.${global} must fail loudly, in app.jsx, rather than load on a fallback`,
  );
}

// A beforeScripts that traps the assignment of window[name] and holds
// replace(assigned, window) in its place. A script that destructures
// window[name] when it loads, or reads it later, gets the replacement.
export function trapAtLoad(name, replace) {
  return window => {
    let held;
    Object.defineProperty(window, name, {
      configurable: true,
      enumerable: true,
      get: () => held,
      set(assigned) {
        held = replace(assigned, window);
      },
    });
  };
}

// trapAtLoad for a module of functions: holds a copy of window[name] in which
// each function named in `wrappers` is replaced by wrappers[fn](real, window).
// A module's own internal calls go through its local bindings and never reach
// a wrapper.
export function wrapAtLoad(name, wrappers) {
  return trapAtLoad(name, (assigned, window) => {
    const replaced = { ...assigned };
    for (const [fn, wrap] of Object.entries(wrappers)) {
      assert.equal(typeof assigned[fn], 'function', `${name} has no function ${fn}`);
      replaced[fn] = wrap(assigned[fn], window);
    }
    return replaced;
  });
}

// Records the props of every render of each DF_CHARTS component in `names`,
// in seen[name]. Pass `beforeScripts` to openWindow: it wraps each named
// component at load (wrapAtLoad) with one that records, then renders the real
// one, so a .jsx that destructures DF_CHARTS at load (tabs.jsx) renders the
// wrapper too, as does one reading C.X at render time. A component's own
// internal use of another (StatTile's Sparkline) is not recorded.
export function chartRecorder(names) {
  const seen = Object.fromEntries(names.map(name => [name, []]));
  const recording = name => (real, window) => props => {
    seen[name].push(props);
    return window.React.createElement(real, props);
  };
  const beforeScripts = wrapAtLoad('DF_CHARTS', Object.fromEntries(names.map(name => [name, recording(name)])));
  return { seen, beforeScripts };
}

// A list the window built has the window's Array prototype, which
// deepStrictEqual refuses to equate with node's: compare a node copy.
export const own = list => [...list];

export function oneByTestId(root, testId) {
  const found = root.querySelectorAll(`[data-testid="${testId}"]`);
  assert.equal(found.length, 1, `expected exactly one [data-testid="${testId}"], found ${found.length}`);
  return found[0];
}

// Every span under `root` that renders `descriptor`: its title, its whole
// text as the label, and each of its classes.
export function spansDescribedBy(root, descriptor) {
  return [...root.querySelectorAll('span')].filter(
    span =>
      span.title === descriptor.title &&
      span.textContent === descriptor.label &&
      descriptor.cls.split(' ').every(cls => span.classList.contains(cls)),
  );
}

// The one StatTile whose label reads `label`.
export function statTile(container, label) {
  const tiles = [...container.querySelectorAll('.kpi')].filter(
    tile => tile.querySelector('.lbl')?.firstChild?.textContent === label,
  );
  assert.equal(tiles.length, 1, `expected exactly one "${label}" StatTile`);
  return tiles[0];
}

// The `d` of a StatTile's Sparkline line: its last path, drawn over the
// area; null when the tile draws no spark.
export function sparkLine(tile) {
  const paths = tile.querySelectorAll('.spark svg path');
  return paths.length === 0 ? null : paths[paths.length - 1].getAttribute('d');
}

// What datum.js::datumView reads of `datum` now under `format`: the expected
// text and tooltip of a DatumReading drawn from it.
export function view(window, datum, format) {
  return window.DF_DATUM.datumView(datum, { now: Date.now(), format });
}

// A panel head's meta slot (the caption beside its title).
export function metaOf(panel) {
  return panel.querySelector('.panel-head > .meta');
}

// The one panel whose title starts with `prefix`.
export function panelTitled(container, prefix) {
  const titles = [...container.querySelectorAll('.panel-head > .title')].filter(title => title.textContent.startsWith(prefix));
  assert.equal(titles.length, 1, `expected exactly one panel titled "${prefix}…"`);
  return titles[0].closest('.panel');
}

// The one button whose whole text reads `text`.
export function buttonReading(container, text) {
  const found = [...container.querySelectorAll('button')].filter(button => button.textContent === text);
  assert.equal(found.length, 1, `expected exactly one "${text}" button, found ${found.length}`);
  return found[0];
}

// Every ProjectGroup head (tabs.jsx::ProjectGroup), in rendered order.
export function groupHeads(container) {
  return [...container.querySelectorAll('.proj-head')];
}

// Each ProjectGroup's label, in rendered order.
export function groupLabels(container) {
  return groupHeads(container).map(head => head.querySelector('.name').textContent);
}

// The panel of the ProjectGroup labelled `label`.
export function group(container, label) {
  const head = groupHeads(container).find(candidate => candidate.querySelector('.name').textContent === label);
  assert.ok(head, `no group labelled ${label}`);
  return head.closest('.panel');
}

// The census pips of a ProjectGroup panel: the last pip per census view in
// its head's summary (the Orchestrators and Tasks tabs both draw one per view).
export function censusPips(window, group) {
  const pips = [...group.querySelectorAll('.proj-head .summary > .pip')];
  return pips.slice(pips.length - window.DF_TASK_SNAPSHOT.CENSUS_VIEWS.length);
}

// The page toolbar's filter control whose label reads `label`, if any.
export function toolbarControl(root, label) {
  return [...root.querySelectorAll('.toolbar .multi')].find(multi => multi.querySelector('.lbl')?.textContent === label);
}

// The whole page mounted on a window `seed` filled first: a harness plus the
// #root its mountPage() returned, as `root`, the shape openTab takes. The test
// asserts the window's reports itself (openContainingWindow).
export function openPage(t, seed) {
  const harness = openContainingWindow(t);
  seed(harness.window);
  return { ...harness, root: harness.mountPage() };
}

// A colour as the window's CSSOM serialises a style value: oklch(0.80 ...)
// reads back as oklch(0.8 ...).
export function styledColor(window, color) {
  const probe = window.document.createElement('span');
  probe.style.background = color;
  return probe.style.background;
}

export const NOTICE_SELECTOR = '[data-testid$="-render-failure-banner"]';

export function failureNotices(root) {
  return [...root.querySelectorAll(NOTICE_SELECTOR)];
}

export function noticeLines(notice) {
  return [...notice.children].map(line => line.textContent);
}

export function railButton(root, label) {
  const button = [...root.querySelectorAll('.rail-nav button')].find(candidate =>
    [...candidate.children].some(part => part.textContent === label),
  );
  assert.ok(button, `the rail has no "${label}" button`);
  return button;
}

// `page` is a harness plus the #root its mountPage() returned, as `root`.
export function openTab(page, label) {
  click(page.window, railButton(page.root, label));
}

// The Tasks tab's graph node for `task`, found by its title.
export function graphNode(container, task) {
  return [...container.querySelectorAll('.node')].find(node => node.querySelector('.ttl')?.textContent === task.title);
}

// The Orchestrators table's row for `task`, found by its id cell.
export function orchTaskRow(window, container, task) {
  const idText = window.DF_SHELL.taskId(task.id);
  return [...container.querySelectorAll('tbody tr')].find(tr => tr.querySelector('td')?.textContent === idText);
}

// By PRD is the Tasks tab's default view, and it draws no graph until a lanes
// row opens; a test that reads graph nodes lists each of `projects` flat
// first, as a user who chose the list would have stored it. Each call replaces
// the stored views.
export function listFlat(window, ...projects) {
  const views = Object.fromEntries(projects.map(project => [project, 'flat']));
  window.localStorage.setItem('df.tasksGroupByPrd', JSON.stringify(views));
}

// The Tasks tab, mounted with `tabProps`, with its detail pane opened on `task`
// by clicking its graph node; undefined unless the pane names that task.
export function taskDetailOf(harness, task, tabProps) {
  listFlat(harness.window, task.project);
  const { container } = harness.mount(harness.window.DF_TASKS.TasksTab, tabProps);
  const node = graphNode(container, task);
  assert.ok(node, 'the task never reached the graph, so it cannot be selected');
  click(harness.window, node);
  const detail = container.querySelector('.task-detail');
  const idText = harness.window.DF_SHELL.taskId(task.id);
  return detail?.querySelector('.sub')?.textContent.includes(idText) ? detail : undefined;
}

// The "Module locks" label and the element it heads in a Task-detail pane, or
// null when the pane draws no such section.
export function moduleLocksSection(detail) {
  const label = [...detail.querySelectorAll('.section-lbl')].find(lbl => lbl.textContent.startsWith('Module locks'));
  return label ? { label, body: label.nextElementSibling } : null;
}

export const UNIT_NOTICE_TESTID = 'unit-render-failure-banner';
const SIBLING_TESTID = 'boundary-sibling';

// The boundary around `child`, beside a sibling that is outside it.
export function mountInsideBoundary(harness, child) {
  const { React, DF_SHELL, DF_RENDER_FAILURE } = harness.window;
  const describe = thrown => DF_RENDER_FAILURE.tabRenderFailureNotice('Overview', thrown);
  const Page = () =>
    React.createElement(
      'div',
      null,
      React.createElement(DF_SHELL.RenderFailureBoundary, { describe, testId: UNIT_NOTICE_TESTID }, child),
      React.createElement('span', { 'data-testid': SIBLING_TESTID }, 'outside the boundary'),
    );
  const { container } = harness.mount(Page);
  return { container, describe };
}

export function assertSiblingRenders(container) {
  assert.equal(container.querySelector(`[data-testid="${SIBLING_TESTID}"]`)?.textContent, 'outside the boundary');
}

// Every key the window's localStorage holds.
export function storedKeys(window) {
  const { localStorage } = window;
  return Array.from({ length: localStorage.length }, (_, i) => localStorage.key(i));
}

// The value stored under `key`, parsed, or null when the key is absent.
export function storedValue(window, key) {
  const raw = window.localStorage.getItem(key);
  return raw === null ? null : JSON.parse(raw);
}

// Fills storage until jsdom's own quota refuses a single character more, and
// returns the error that refusal threw.
export function fillStorageToQuota(storage) {
  let refusal = null;
  let written = 0;
  for (let size = 1 << 20; size >= 1; size >>= 1) {
    const chunk = 'x'.repeat(size);
    for (;;) {
      try {
        storage.setItem(`fill.${written}`, chunk);
        written += 1;
      } catch (error) {
        refusal = error;
        break;
      }
    }
  }
  return refusal;
}
