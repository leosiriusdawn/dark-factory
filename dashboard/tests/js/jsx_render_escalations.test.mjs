// The Escalations tab's sidebar render seams (tab_escalations.jsx::EscalationSidebar):
// the check-owner section escalation_check_owner.js::checkOwnerPanel shapes,
// and the linked task's description read on demand through
// data.js::ON_DEMAND_KEYS.taskProse. The real .jsx renders in a jsdom window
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
  assert.ok(dialog.textContent.includes('why it exists'), dialog.textContent);
  assert.equal(dialog.textContent.includes('loading…'), false, dialog.textContent);
});

test("tab_escalations.jsx::EscalationSidebar says the linked task's description could not be fetched when its taskProse read fails", async t => {
  const harness = openWindow(t);
  const { window } = harness;
  allowAsyncAct(window);
  const uid = `${PROJECT}/T-${PROSE_TASK}`;
  stubProseFetch(window, uid, { ok: false, status: 503, json: async () => ({}) });

  const dialog = openSidebar(harness, linkedTaskRow(undefined));
  await settle(window);

  assert.ok(dialog.textContent.includes(PROSE_UNAVAILABLE), dialog.textContent);
  assert.equal(dialog.textContent.includes('loading…'), false, dialog.textContent);
});
