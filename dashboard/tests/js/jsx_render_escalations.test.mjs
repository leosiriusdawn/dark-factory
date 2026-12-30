// The Escalations tab's sidebar render seams (tab_escalations.jsx::EscalationSidebar):
// the check-owner section escalation_check_owner.js::checkOwnerPanel shapes;
// the linked task's description read on demand through
// data.js::ON_DEMAND_KEYS.taskProse; the escalation's own detail read on demand
// through data.js::ON_DEMAND_KEYS.escalationRecord, including from the
// cross-tab focus handoff; and the folded-duplicate count in the header. The
// real .jsx renders in a jsdom window
// (dom_harness.mjs); every expected value comes from calling the classic-script
// helpers, never from source text.
//
// A separate file from jsx_render.test.mjs, which tests several tabs and is
// past the 2,000-line alarm; each file pays the Babel compile once, in its own
// process.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { allowAsyncAct, click, oneByTestId, openWindow, settle, stubFetch } from './_render_helpers.mjs';
import { seedDashboardData } from './dom_harness.mjs';
import { escalationRow, escalationsPayload, receiptsFor, wireDatum } from './wire_fixtures.mjs';

const PROJECT = 'p';

// ── Decision 7: the sidebar's check-owner section (escalation_check_owner.js::checkOwnerPanel) ──
// A dependency_capability record names two tasks: its own task_id is the
// blocked dependent, and delivered_check_owner.task_id is the owner whose
// declaration sites are edited. The fixture ids differ, so a swap is caught.

const CHECK_OWNER_TASK = '7514';
const CHECK_DEPENDENT_TASK = '7600';
const CHECK_SIDECAR_PATH = 'plans/x.capabilities.yaml';

function checkOwnerRow(deliveredCheckOwner) {
  return escalationRow({
    id: `esc-${CHECK_DEPENDENT_TASK}-1`,
    taskId: CHECK_DEPENDENT_TASK,
    summary: 'delivered check graph-index-provisioned fails on main',
    project: PROJECT,
    deliveredCheckOwner,
  });
}

function declaredCheckOwner(sidecar) {
  return { task_id: CHECK_OWNER_TASK, check_name: 'graph-index-provisioned', sidecar };
}

function shownTaskId(window, id) {
  return `T-${window.DF_SHELL.taskId(id)}`;
}

// Land `row` as the only escalation, open the tab, click the row, and return
// the sidebar it opens.
function openSidebar(harness, row) {
  const { window } = harness;
  seedDashboardData(window, {
    ESCALATIONS: escalationsPayload([{ project: PROJECT, rows: [row] }]),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ESCALATIONS']),
  });
  const { container } = harness.mount(window.DF_TABS.EscalationsTab, { projectFilter: [] });
  const tableRow = [...container.querySelectorAll('tbody tr')].find(
    tr => tr.querySelector('td')?.textContent === shownTaskId(window, row.task_id),
  );
  assert.ok(tableRow, "the escalation's row did not render, so its sidebar cannot be opened");
  click(window, tableRow);
  const dialog = container.querySelector('[role="dialog"]');
  assert.ok(dialog, 'clicking the row opened no sidebar');
  return dialog;
}

test("tab_escalations.jsx::EscalationSidebar renders checkOwnerPanel's owner, check, declaration sites and dependent", t => {
  const harness = openWindow(t);
  const row = checkOwnerRow(declaredCheckOwner({ path: CHECK_SIDECAR_PATH, on_main: 'declares' }));
  const dialog = openSidebar(harness, row);

  const panel = harness.window.DF_ESCALATION_CHECK_OWNER.checkOwnerPanel(row);
  const owner = shownTaskId(harness.window, panel.ownerTaskId);
  const dependent = shownTaskId(harness.window, panel.dependentTaskId);
  assert.notEqual(owner, dependent, 'the fixture must make the owner and the dependent differ');
  const section = oneByTestId(dialog, 'esc-check-owner');

  const ownerLine = oneByTestId(section, 'esc-check-owner-owner').textContent;
  assert.ok(ownerLine.includes(owner) && ownerLine.includes(panel.checkName), ownerLine);
  assert.ok(!ownerLine.includes(dependent), `the owner line names the dependent: ${ownerLine}`);

  const metadataSite = oneByTestId(section, 'esc-check-owner-metadata').textContent;
  assert.ok(metadataSite.includes(owner) && metadataSite.includes(panel.checkName), metadataSite);

  const sidecarSite = oneByTestId(section, 'esc-check-owner-sidecar').textContent;
  assert.ok(sidecarSite.includes(panel.sidecarPath) && sidecarSite.includes(panel.sidecarCaption), sidecarSite);

  const dependentLine = oneByTestId(section, 'esc-check-owner-dependent').textContent;
  assert.ok(dependentLine.includes(dependent), dependentLine);
  assert.ok(!dependentLine.includes(owner), `the dependent line names the owner: ${dependentLine}`);
});

test("tab_escalations.jsx::EscalationSidebar tones an unverified sidecar's caption with checkOwnerPanel's tone", t => {
  const harness = openWindow(t);
  const row = checkOwnerRow(declaredCheckOwner({ path: CHECK_SIDECAR_PATH, on_main: 'unverified' }));
  const dialog = openSidebar(harness, row);

  const panel = harness.window.DF_ESCALATION_CHECK_OWNER.checkOwnerPanel(row);
  assert.ok(panel.sidecarTone, 'the fixture must be a toned sidecar state');
  const captions = [...oneByTestId(dialog, 'esc-check-owner-sidecar').querySelectorAll('span')].filter(
    span => span.textContent === panel.sidecarCaption,
  );
  assert.equal(captions.length, 1, 'the sidecar site must render its caption in exactly one span');
  assert.ok(captions[0].classList.contains(panel.sidecarTone), captions[0].className);
});

test("tab_escalations.jsx::EscalationSidebar renders checkOwnerPanel's no-sidecar caption and no sidecar path", t => {
  const harness = openWindow(t);
  const row = checkOwnerRow(declaredCheckOwner(null));
  const dialog = openSidebar(harness, row);

  const panel = harness.window.DF_ESCALATION_CHECK_OWNER.checkOwnerPanel(row);
  assert.equal(panel.sidecarPath, null);
  const sidecarSite = oneByTestId(dialog, 'esc-check-owner-sidecar');
  assert.ok(sidecarSite.textContent.includes(panel.sidecarCaption), sidecarSite.textContent);
  assert.equal(sidecarSite.querySelector('.mono'), null, 'a site with no sidecar renders no sidecar path');
  assert.ok(!dialog.textContent.includes(CHECK_SIDECAR_PATH), 'the sidebar names a sidecar path it was not given');
  oneByTestId(dialog, 'esc-check-owner-owner');
});

test("tab_escalations.jsx::EscalationSidebar renders a sidecar with no path or on_main as a sidecar, in checkOwnerPanel's words", t => {
  const harness = openWindow(t);
  const row = checkOwnerRow(declaredCheckOwner({}));
  const dialog = openSidebar(harness, row);

  const panel = harness.window.DF_ESCALATION_CHECK_OWNER.checkOwnerPanel(row);
  const sidecarSite = oneByTestId(dialog, 'esc-check-owner-sidecar');
  assert.equal(sidecarSite.querySelector('.mono')?.textContent, panel.sidecarPath, 'a pathless sidecar must keep its path slot');
  assert.ok(sidecarSite.textContent.includes(panel.sidecarCaption), sidecarSite.textContent);
  assert.ok(!dialog.textContent.includes('undefined'), dialog.textContent);
});

test('tab_escalations.jsx::EscalationSidebar renders no check-owner section without an owner, the same for an absent key as for null', t => {
  const absentHarness = openWindow(t);
  const absent = checkOwnerRow(undefined);
  assert.equal('delivered_check_owner' in absent, false, 'the fixture must make absence real, not undefined-valued');
  const absentDialog = openSidebar(absentHarness, absent);
  assert.equal(absentHarness.window.DF_ESCALATION_CHECK_OWNER.checkOwnerPanel(absent), null);
  assert.equal(absentDialog.querySelector('[data-testid="esc-check-owner"]'), null);

  const nullHarness = openWindow(t);
  const nullDialog = openSidebar(nullHarness, checkOwnerRow(null));

  assert.equal(nullDialog.innerHTML, absentDialog.innerHTML);
});

// ── The sidebar's linked-task description (data.js::ON_DEMAND_KEYS.taskProse) ──
// Task rows carry no prose, so the drawer reads the linked task's description
// through the on-demand read the Task Detail pane uses, addressed by the uid
// active_tasks.task_uid builds: `<project>/T-<id>`.

const PROSE_TASK = '7700';
const PROSE_URL_PREFIX = '/api/v2/dashboard/task/';

function linkedTaskRow(task) {
  return escalationRow({ id: `esc-${PROSE_TASK}-1`, taskId: PROSE_TASK, summary: 'needs a ruling', project: PROJECT, task });
}

// Answers the taskProse url for `uid` with `response`, a fetch Response or a
// promise of one. Returns every url asked for.
function stubProseFetch(window, uid, response) {
  return stubFetch(window, { [window.DF_DATA_LOADER.ON_DEMAND_KEYS.taskProse.url(uid)]: response });
}

function proseResponse(window, uid, prose) {
  const { key } = window.DF_DATA_LOADER.ON_DEMAND_KEYS.taskProse;
  return { ok: true, status: 200, json: async () => ({ [key(uid)]: prose }) };
}

const PROSE_UNAVAILABLE = 'The description of this task could not be fetched.';

test("tab_escalations.jsx::EscalationSidebar renders the linked task's description from the taskProse on-demand read", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const uid = `${PROJECT}/T-${PROSE_TASK}`;
  const asked = stubProseFetch(window, uid, proseResponse(window, uid, { description: 'why it exists', details: '' }));
  const row = linkedTaskRow(undefined);
  assert.equal('description' in row.task.value, false, 'the card itself must carry no description');

  const dialog = openSidebar(harness, row);
  await settle(window);

  assert.ok(dialog.textContent.includes('why it exists'), dialog.textContent);
  assert.deepEqual(
    asked.filter(url => url.startsWith(PROSE_URL_PREFIX)),
    [window.DF_DATA_LOADER.ON_DEMAND_KEYS.taskProse.url(uid)],
  );
});

test('tab_escalations.jsx::EscalationSidebar requests no taskProse for a card that is a hole', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const uid = `${PROJECT}/T-${PROSE_TASK}`;
  const asked = stubProseFetch(window, uid, proseResponse(window, uid, { description: 'why it exists', details: '' }));
  const row = linkedTaskRow(wireDatum(null, { state: 'unknown', reason: 'the task could not be read' }));

  const dialog = openSidebar(harness, row);
  await settle(window);

  assert.ok(dialog.textContent.includes('the task could not be read'), dialog.textContent);
  assert.deepEqual(asked.filter(url => url.startsWith(PROSE_URL_PREFIX)), []);
});

test("tab_escalations.jsx::EscalationSidebar shows loading… until the linked task's taskProse read answers", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const uid = `${PROJECT}/T-${PROSE_TASK}`;
  let answer;
  stubProseFetch(window, uid, new Promise(resolve => { answer = resolve; }));

  const dialog = openSidebar(harness, linkedTaskRow(undefined));
  await settle(window);
  assert.ok(dialog.textContent.includes('loading…'), dialog.textContent);

  answer(proseResponse(window, uid, { description: 'why it exists', details: '' }));
  await settle(window);
  const linked = oneByTestId(dialog, 'esc-linked-task').textContent;
  assert.ok(linked.includes('why it exists'), linked);
  assert.equal(linked.includes('loading…'), false, linked);
});

test("tab_escalations.jsx::EscalationSidebar says the linked task's description could not be fetched when its taskProse read fails", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const uid = `${PROJECT}/T-${PROSE_TASK}`;
  stubProseFetch(window, uid, { ok: false, status: 503, json: async () => ({}) });

  const dialog = openSidebar(harness, linkedTaskRow(undefined));
  await settle(window);

  const linked = oneByTestId(dialog, 'esc-linked-task').textContent;
  assert.ok(linked.includes(PROSE_UNAVAILABLE), linked);
  assert.equal(linked.includes('loading…'), false, linked);
});

// ── The sidebar's escalation detail (data.js::ON_DEMAND_KEYS.escalationRecord) ──
// /escalations rows carry no detail, so the drawer reads the escalation's own
// record on demand, addressed by its queue (the ESCALATIONS subsection id,
// which escalationsPayload makes the project) and its id. The linked-task
// prose read above stays pending here: these assertions are scoped to the
// Detail section, and those to the linked-task section.

const RECORD_ROW_ID = `esc-${PROSE_TASK}-1`;
const RECORD_URL = `/api/v2/dashboard/escalation/${RECORD_ROW_ID}/${PROJECT}`;
const DETAIL_UNAVAILABLE = 'The detail of this escalation could not be fetched.';

// Answers RECORD_URL with `response`, a fetch Response or a promise of one.
// Returns every url asked for.
function stubRecordFetch(window, response) {
  assert.equal(
    window.DF_DATA_LOADER.ON_DEMAND_KEYS.escalationRecord.url(
      window.DF_DATA_LOADER.escalationAddress({ queue: PROJECT, id: RECORD_ROW_ID }),
    ),
    RECORD_URL,
    "the record stub must answer the url the sidebar's address builds",
  );
  return stubFetch(window, { [RECORD_URL]: response });
}

function recordResponse(row, detail) {
  return { ok: true, status: 200, json: async () => ({ ESCALATION_RECORD: { ...row, detail } }) };
}

function recordRequests(asked) {
  return asked.filter(url => url.startsWith('/api/v2/dashboard/escalation/'));
}

test("tab_escalations.jsx::EscalationSidebar renders the escalation's detail from its escalationRecord read", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const row = linkedTaskRow(undefined);
  assert.equal('detail' in row, false, 'the row itself must carry no detail');
  const asked = stubRecordFetch(window, recordResponse(row, 'the whole story'));

  const dialog = openSidebar(harness, row);
  await settle(window);

  assert.deepEqual(recordRequests(asked), [RECORD_URL]);
  const detail = oneByTestId(dialog, 'esc-detail').textContent;
  assert.ok(detail.includes('the whole story'), detail);
});

test("tab_escalations.jsx::EscalationSidebar shows loading… in the Detail section until the record read answers", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const row = linkedTaskRow(undefined);
  let answer;
  stubRecordFetch(window, new Promise(resolve => { answer = resolve; }));

  const dialog = openSidebar(harness, row);
  await settle(window);
  assert.ok(oneByTestId(dialog, 'esc-detail').textContent.includes('loading…'));

  answer(recordResponse(row, 'the whole story'));
  await settle(window);
  const detail = oneByTestId(dialog, 'esc-detail').textContent;
  assert.ok(detail.includes('the whole story'), detail);
  assert.equal(detail.includes('loading…'), false, detail);
});

test("tab_escalations.jsx::EscalationSidebar says the escalation's detail could not be fetched when its record read fails", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  stubRecordFetch(window, { ok: false, status: 404, json: async () => ({ error: 'escalation_not_found' }) });

  const dialog = openSidebar(harness, linkedTaskRow(undefined));
  await settle(window);

  const detail = oneByTestId(dialog, 'esc-detail').textContent;
  assert.ok(detail.includes(DETAIL_UNAVAILABLE), detail);
  assert.equal(detail.includes('loading…'), false, detail);
});

test('tab_escalations.jsx::EscalationSidebar renders no Detail section for a record whose detail is empty', async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const row = linkedTaskRow(undefined);
  const asked = stubRecordFetch(window, recordResponse(row, ''));

  const dialog = openSidebar(harness, row);
  await settle(window);

  assert.deepEqual(recordRequests(asked), [RECORD_URL]);
  assert.equal(dialog.querySelector('[data-testid="esc-detail"]'), null);
  assert.equal(dialog.textContent.includes(DETAIL_UNAVAILABLE), false, dialog.textContent);
});

test("tab_escalations.jsx::EscalationSidebar shows a row's folded-duplicate count in its header, and none at zero", t => {
  const foldedHarness = openWindow(t);
  const folded = escalationRow({
    id: RECORD_ROW_ID, taskId: PROSE_TASK, summary: 'needs a ruling', project: PROJECT, dedupeCount: 3,
  });
  const foldedDialog = openSidebar(foldedHarness, folded);
  assert.ok(oneByTestId(foldedDialog, 'esc-dedupe-count').textContent.includes('3'));

  const singleHarness = openWindow(t);
  const single = escalationRow({ id: RECORD_ROW_ID, taskId: PROSE_TASK, summary: 'needs a ruling', project: PROJECT });
  assert.equal(single.dedupe_count, 0);
  const singleDialog = openSidebar(singleHarness, single);
  assert.equal(singleDialog.querySelector('[data-testid="esc-dedupe-count"]'), null);
});

// The cross-tab focus handoff (escalation_focus.js::findEscalationRow) opens
// the same sidebar, and the queue it addresses the record by is the focus's
// own, not a table subsection's. The focused row sits in the SECOND queue,
// whose id is a path: a dropped or mis-set queue would ask for another url.

test("tab_escalations.jsx::EscalationsTab opens a focused row's sidebar and reads its record from the focus's queue", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const queue = '/home/op/src/other-project';
  const focusedUrl = `/api/v2/dashboard/escalation/${RECORD_ROW_ID}/%2Fhome%2Fop%2Fsrc%2Fother-project`;
  const row = escalationRow({ id: RECORD_ROW_ID, taskId: PROSE_TASK, summary: 'needs a ruling', project: queue });
  const elsewhere = escalationRow({ id: 'esc-7800-1', taskId: '7800', summary: 'another queue', project: PROJECT });
  const asked = stubFetch(window, { [focusedUrl]: recordResponse(row, 'the focused story') });
  seedDashboardData(window, {
    ESCALATIONS: escalationsPayload([{ project: PROJECT, rows: [elsewhere] }, { project: queue, rows: [row] }]),
    __receipt: receiptsFor(window.DF_DATA_LOADER, ['ESCALATIONS']),
  });

  const { container } = harness.mount(window.DF_TABS.EscalationsTab, {
    projectFilter: [], focus: { queue, id: RECORD_ROW_ID }, onFocusConsumed: () => {},
  });
  await settle(window);

  const dialog = container.querySelector('[role="dialog"]');
  assert.ok(dialog, 'the focus opened no sidebar');
  assert.deepEqual(recordRequests(asked), [focusedUrl]);
  const detail = oneByTestId(dialog, 'esc-detail').textContent;
  assert.ok(detail.includes('the focused story'), detail);
});
