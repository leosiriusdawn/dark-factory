// The render tests' hand-built DF_DATA payloads (wire_fixtures.mjs), checked
// against the bodies the real routes serve (test_boundary_js.py builds them).
// A builder may leave out a key a route serves, but never emit one it does
// not, so a server-side rename fails here rather than leaving the render
// tests green on a shape no route serves. Where a served shape is a fixed
// contract, the builder must match it exactly.
import { test } from 'node:test';
import assert from 'node:assert/strict';

import { loadClient, payload } from './_boundary_client.mjs';
import {
  burndownBlock,
  burndownProjectBlock,
  chainLink,
  chainOf,
  costsPayload,
  escalationAnalytics,
  escalationRow,
  escalationsPayload,
  mergeQueueBlock,
  memoryOps,
  mergeRecentRow,
  mergeVerifyRow,
  openEscalationItem,
  performanceEntry,
  qualityBody,
  qualityComparison,
  qualityMarker,
  qualityMarkers,
  qualityMetric,
  qualityModuleRow,
  qualityPayload,
  qualitySnapshotPoint,
  qualitySnapshots,
  recentVerifiesValue,
  schedulerLockRow,
  schedulerModule,
  schedulerSnapshot,
  taskCensus,
  taskRow,
  tasksSnapshotEntry,
  verdictVoidRow,
  verifyCancelRow,
  verifyRow,
  verifyingNowValue,
  wireDatum,
} from './wire_fixtures.mjs';
import schedulerWire from '../../src/dashboard/static/redux/scheduler_wire.js';
import tasksWire from '../../src/dashboard/static/redux/tasks_wire.js';
import escalationsWire from '../../src/dashboard/static/redux/escalations_wire.js';

const { expandSchedulerWire } = schedulerWire;
const { expandTasksSnapshot } = tasksWire;
const { expandEscalations } = escalationsWire;

function isRecord(x) {
  return typeof x === 'object' && x !== null;
}

// Every key `built` carries, at every depth, is a key `served` carries at the
// same place, holding an object exactly where `served` holds one. Lists are
// compared by their first elements; a built null stands for any value.
function assertBuiltKeysServed(built, served, where) {
  if (!isRecord(built)) {
    assert.ok(built === null || !isRecord(served), `${where} is built as ${built}, but served as an object`);
    return;
  }
  assert.ok(isRecord(served), `${where} is built as ${Array.isArray(built) ? 'a list' : 'an object'}, but served as ${served}`);
  assert.equal(Array.isArray(built), Array.isArray(served), `${where}: built and served disagree on being a list`);
  if (Array.isArray(built)) {
    if (built.length > 0 && served.length > 0) assertBuiltKeysServed(built[0], served[0], `${where}[0]`);
    return;
  }
  for (const key of Object.keys(built)) {
    assert.ok(key in served, `${where}.${key} is built, but the route serves only ${Object.keys(served).join(', ')}`);
    assertBuiltKeysServed(built[key], served[key], `${where}.${key}`);
  }
}

function assertSameKeys(built, served, where) {
  assert.deepEqual(Object.keys(built).sort(), Object.keys(served).sort(), `${where}: the builder's keys are not the served ones`);
}

// The builders make the shape DF_DATA holds, which is the served snapshot once
// tasks_wire.js has expanded it.
function heldTasksSnapshot(scenario) {
  return expandTasksSnapshot(payload(scenario).TASKS_SNAPSHOT);
}

test('a TASKS_SNAPSHOT entry is built with exactly the keys /tasks serves for one', () => {
  const vocab = loadClient().window.DF_TASK_VOCAB;
  const served = heldTasksSnapshot('census_fresh')['dark-factory'];
  const built = tasksSnapshotEntry([], taskCensus({}, vocab));

  assertBuiltKeysServed(built, served, 'TASKS_SNAPSHOT[project]');
  assertSameKeys(built, served, 'TASKS_SNAPSHOT[project]');
  assertSameKeys(wireDatum(null), served.census, 'the census Datum');
  for (const part of ['counts', 'views', 'sub_views']) {
    assertSameKeys(built.census.value[part], served.census.value[part], `census.value.${part}`);
  }
});

test('a TASKS_SNAPSHOT row is built only with keys /tasks serves on one', () => {
  const served = heldTasksSnapshot('census_fresh')['dark-factory'].rows.value;
  assert.ok(served.length > 0, 'the census_fresh body serves no task rows to check the builder against');

  assertBuiltKeysServed(taskRow(), served[0], 'TASKS_SNAPSHOT[project].rows.value[0]');
});

test('a burndown block is built only with keys /burndown serves, in the aggregate and per project', () => {
  const vocab = loadClient().window.DF_TASK_VOCAB;
  const served = payload('burndown_ragged');
  const verdict = { alarm: true, cap: 4, peak: 6, breachCount: 1 };

  assertBuiltKeysServed(burndownBlock(vocab, 2, { ...verdict, projects: ['A'] }), served.BURNDOWN, 'BURNDOWN');
  for (const [project, block] of Object.entries(served.BURNDOWN_BY_PROJECT)) {
    assertBuiltKeysServed(burndownProjectBlock(vocab, 2, 3, verdict), block, `BURNDOWN_BY_PROJECT.${project}`);
  }
});

test('a burndown block built with a series function or a completed_per_day still carries only served keys', () => {
  const vocab = loadClient().window.DF_TASK_VOCAB;
  const served = payload('burndown_ragged');
  const verdict = { alarm: true, cap: 4, peak: 6, breachCount: 1 };
  const series = (member, sample) => 10 * member + sample;
  const completedPerDay = { labels: ['2026-10-13', '2026-10-14'], values: [1, 2] };
  const columnsOf = block => Object.values(vocab.SERIES_KEYS).map(key => block[key]);
  const named = sampleCount => Object.values(vocab.SERIES_KEYS).map((_, member) =>
    Array.from({ length: sampleCount }, (__, sample) => series(member, sample)));

  const aggregate = burndownBlock(vocab, 3, { ...verdict, projects: ['A'] }, { series });
  assert.deepEqual(columnsOf(aggregate), named(3), 'every aggregate series column holds the values `series` names');
  assertBuiltKeysServed(aggregate, served.BURNDOWN, 'BURNDOWN (series)');

  const perProject = burndownProjectBlock(vocab, 2, 3, verdict, { series, completedPerDay });
  assert.deepEqual(columnsOf(perProject), named(2), 'every per-project series column holds the values `series` names');
  assert.deepEqual(perProject.completed_per_day, completedPerDay);
  assert.ok(!('completed_per_day' in burndownProjectBlock(vocab, 2, 3, verdict)), 'without the option, no completed_per_day is built');
  const servedBlocks = Object.entries(served.BURNDOWN_BY_PROJECT);
  assert.ok(servedBlocks.length > 0, 'burndown_ragged serves no per-project block to check against');
  for (const [project, block] of servedBlocks) {
    assertBuiltKeysServed(perProject, block, `BURNDOWN_BY_PROJECT.${project} (series, completed_per_day)`);
  }
});

test('a MEMORY_OPS block is built only with keys /memory-graphs serves, measured and unmeasured', () => {
  const served = payload('memory_ops').MEMORY_OPS;
  const servedMissing = payload('memory_ops_missing').MEMORY_OPS;
  assert.equal(served.totals.state, 'fresh', 'the memory_ops body serves no measured window to check against');
  assert.ok(served.by_operation.length > 0, 'the memory_ops body serves no by_operation row to check against');
  const built = memoryOps({
    labels: ['08:00', '09:00'], reads: [3, 0], writes: [2, 1], other: [1, 0], byOperation: [['search', 7]],
  });

  assertBuiltKeysServed(built, served, 'MEMORY_OPS');
  assertSameKeys(built, served, 'MEMORY_OPS');
  for (const reading of ['totals', 'newest_hour_total']) {
    assertSameKeys(built[reading], served[reading], `the MEMORY_OPS ${reading} Datum`);
  }
  assertSameKeys(built.totals.value, served.totals.value, 'the MEMORY_OPS totals value');
  assertSameKeys(built.by_operation[0], served.by_operation[0], 'a MEMORY_OPS by_operation row');

  const unmeasured = memoryOps({ unmeasured: 'the write journal could not be opened' });
  assertBuiltKeysServed(unmeasured, servedMissing, 'MEMORY_OPS (unmeasured)');
  assertSameKeys(unmeasured, servedMissing, 'MEMORY_OPS (unmeasured)');
  for (const reading of ['totals', 'newest_hour_total']) {
    assert.equal(servedMissing[reading].state, 'unknown', `this check expects memory_ops_missing to serve ${reading} unknown`);
    assert.equal(unmeasured[reading].state, servedMissing[reading].state);
    assert.equal(unmeasured[reading].value, servedMissing[reading].value);
    assert.equal(unmeasured[reading].as_of, servedMissing[reading].as_of);
  }
  for (const series of ['labels', 'reads', 'writes', 'other', 'total', 'by_operation']) {
    assert.deepEqual(unmeasured[series], servedMissing[series], `an unmeasured window serves ${series} empty`);
  }
});

test('a COSTS payload is built only with keys /costs serves', () => {
  const served = payload('costs_90d').COSTS;
  const built = costsPayload({ today: 12.5, runs: 3, deltaPct: -4 });

  assertBuiltKeysServed(built, served, 'COSTS');
  assertSameKeys(built, served, 'COSTS');
  for (const block of ['summary', 'trend', 'by_model_role']) {
    assertSameKeys(built[block], served[block], `COSTS.${block}`);
  }
});

test('the escalation-analytics payload is built only with keys /escalation-analytics serves', () => {
  const served = payload('analytics_a').ESCALATION_ANALYTICS;
  const item = openEscalationItem({ id: 'esc-1-1', taskId: '1' });

  assertBuiltKeysServed(escalationAnalytics([{ project: 'p', openItems: [item] }]), served, 'ESCALATION_ANALYTICS');

  const views = { queue_pending: wireDatum(2), open_in_history: wireDatum(3) };
  const projectViews = { queue_pending: wireDatum(1), open_in_history: wireDatum(2) };
  const built = escalationAnalytics([{ project: 'p', openItems: [item], views: projectViews, terminal: 4 }], {
    views, parseFailures: 2, generatedAt: '2026-10-01T00:00:00+00:00',
  });
  assert.deepEqual(built.views, views, 'the top-level views override is carried');
  assert.deepEqual(built.per_project[0].views, projectViews, 'the per-project views override is carried');
  assert.equal(built.per_project[0].terminal, 4, 'the terminal override is carried');
  assert.equal(built.parse_failures, 2, 'the parseFailures option is carried');
  assert.equal(built.generated_at, '2026-10-01T00:00:00+00:00', 'the generatedAt option is carried');
  assertBuiltKeysServed(built, served, 'ESCALATION_ANALYTICS with views and terminal');

  // The served body files only pending records, so it serves no level's
  // percentiles and no triage_segments (render-when-present): the entries
  // inside those two are checked as carried, not against a served instance.
  const lifespan = {
    percentiles_by_level: { 1: { p50: 600, p90: 1200 } },
    triage_segments: { count: 1, filed_to_triaged: { p50: 60, p90: 60 }, triaged_to_resolved: { p50: 540, p90: 540 } },
  };
  const withLifespan = escalationAnalytics([{ project: 'p', openItems: [item], lifespan }]);
  assert.deepEqual(withLifespan.per_project[0].lifespan.percentiles_by_level, lifespan.percentiles_by_level,
    'the percentiles_by_level override is carried');
  assert.deepEqual(withLifespan.per_project[0].lifespan.triage_segments, lifespan.triage_segments,
    'the triage_segments override is carried');
  assert.deepEqual(withLifespan.per_project[0].lifespan.open_items, [item], 'a lifespan override keeps the open items');
  const { triage_segments: _segments, ...servedShape } = withLifespan.per_project[0].lifespan;
  assertBuiltKeysServed({ ...servedShape, percentiles_by_level: {} }, served.per_project[0].lifespan,
    'ESCALATION_ANALYTICS.per_project[0].lifespan beside a lifespan override');
  const servedItem = served.per_project[0].lifespan.open_items[0];
  assert.ok(!('pins_recovery' in servedItem), 'this check expects the served item to carry no pins annotation');
  assertSameKeys(item, servedItem, 'an open item with no pins annotation');
});

test('a MERGE_QUEUE block is built only with keys /merge-queue serves', () => {
  const served = payload('merge_7d').MERGE_QUEUE['dark-factory'];

  assertBuiltKeysServed(mergeQueueBlock({ bucketMinutes: 60 }), served, 'MERGE_QUEUE[project]');
});

test('a verifying_now Datum is built only with keys /merge-queue serves', () => {
  const served = payload('merge_live_chain').MERGE_QUEUE['dark-factory'];
  assert.equal(served.verifying_now.state, 'fresh', 'the merge_live_chain body serves no live reading to check against');
  const [servedVerify] = served.verifying_now.value.verifies;
  assert.ok(servedVerify && servedVerify.chain && servedVerify.chain.links.length > 0,
    'the merge_live_chain body serves no verify with a chained link to check the builders against');
  const builtVerify = verifyRow({ chain: chainOf({ links: [chainLink('2', 'live')] }) });
  const built = mergeQueueBlock({
    bucketMinutes: 60, verifyingNow: wireDatum(verifyingNowValue({ verifies: [builtVerify] })),
  });

  assertBuiltKeysServed(built, served, 'MERGE_QUEUE[project]');
  assertSameKeys(verifyingNowValue(), served.verifying_now.value, 'the verifying_now value');
  assertSameKeys(builtVerify, servedVerify, 'a verify row');
  assertSameKeys(builtVerify.chain, servedVerify.chain, 'a chain');
  assertSameKeys(builtVerify.chain.links[0], servedVerify.chain.links[0], 'a chain link');
});

test('the Recent verifies rows are built with exactly the keys /merge-queue serves on each', () => {
  const served = payload('merge_7d').MERGE_QUEUE['dark-factory'].verifies;
  assert.equal(served.state, 'fresh', 'the merge_7d body serves no verifies reading to check against');
  const { value } = served;
  assert.ok(value.rows.length > 0 && value.cancelled.rows.length > 0 && value.voided.rows.length > 0,
    'the merge_7d body serves no verify, cancel and void row to check the builders against');

  assertBuiltKeysServed(recentVerifiesValue(), value, 'MERGE_QUEUE[project].verifies.value');
  assertSameKeys(mergeVerifyRow(), value.rows[0], 'a verify row');
  assertSameKeys(verifyCancelRow(), value.cancelled.rows[0], 'a cancelled verify row');
  assertSameKeys(verdictVoidRow(), value.voided.rows[0], 'a voided verdict row');
});

test('a MERGE_QUEUE recent row is built only with keys /merge-queue serves on one', () => {
  const served = payload('merge_7d').MERGE_QUEUE['dark-factory'].recent;
  assert.ok(served.length > 0, 'the merge_7d body serves no recent rows to check the builder against');

  assertBuiltKeysServed(mergeRecentRow(), served[0], 'MERGE_QUEUE[project].recent[0]');
});

test('a PERFORMANCE entry is built with exactly the keys /performance serves for one', () => {
  const projects = Object.values(payload('performance_all').PERFORMANCE);
  assert.equal(projects.length, 1, 'the performance_all body should serve exactly its one project');
  const [served] = projects;
  assert.ok(served.history_labels.length > 0, 'the performance_all body serves no history to check the builder against');
  const built = performanceEntry({ cards: wireDatum(null), labels: ['2026-10-04T07:00'] });

  assertBuiltKeysServed(built, served, 'PERFORMANCE[project]');
  assertSameKeys(built, served, 'PERFORMANCE[project]');
  for (const block of ['time_centiles_history', 'one_pass_history', 'escalation_history']) {
    assertSameKeys(built[block], served[block], `PERFORMANCE[project].${block}`);
  }
});

test('a SCHEDULER snapshot, a lock row and a module included, is built only with keys DF_DATA holds once /scheduler is expanded', () => {
  const served = expandSchedulerWire(payload('scheduler_offline').SCHEDULER);
  const built = schedulerSnapshot({
    offlineProjects: ['P'],
    rows: [schedulerLockRow({ project: 'H', taskId: '1', lockSet: ['src/m'] })],
    modules: [schedulerModule({ project: 'H', path: 'src/m', holder: '1', holderProject: 'H', parkedBy: '2', parkedOwnerLive: true })],
  });

  assertBuiltKeysServed(built, served, 'SCHEDULER');
});

test('an /escalations payload, a check-owner row included, is built only with keys DF_DATA holds once /escalations is expanded', () => {
  const served = expandEscalations(payload('escalations_check_owner').ESCALATIONS);
  const row = escalationRow({
    id: 'esc-3-1',
    taskId: '3',
    summary: 's',
    project: 'dark-factory',
    deliveredCheckOwner: { task_id: '4', check_name: 'c', sidecar: { path: 'p', on_main: 'declares' } },
  });

  assertBuiltKeysServed(escalationsPayload([{ project: 'dark-factory', rows: [row] }]), served, 'ESCALATIONS');

  const detailed = escalationRow({
    id: 'esc-5-1',
    taskId: '5',
    summary: 's',
    project: 'dark-factory',
    timestamp: '2026-10-14T09:00:00+00:00',
    agentRole: 'implementer',
    worktree: '/w/5',
    workflowState: 'blocked',
    suggestedAction: 'act',
    resolution: 'done',
  });
  const skipped = [{ path: 'esc-bad.json', error: 'Expecting value' }];
  const built = escalationsPayload([{ project: 'dark-factory', rows: [detailed], skipped }]);
  const builtRow = built.subsections[0].escalations[0];
  assert.deepEqual(
    [builtRow.timestamp, builtRow.agent_role, builtRow.worktree, builtRow.workflow_state, builtRow.suggested_action, builtRow.resolution],
    ['2026-10-14T09:00:00+00:00', 'implementer', '/w/5', 'blocked', 'act', 'done'],
    'the row carries every record field it was given',
  );
  assert.deepEqual(built.subsections[0].skipped, skipped, 'the subsection carries its skipped files');
  assert.equal(built.subsections[0].summary.skipped_count, 1, "the subsection's summary counts its skipped files");
  assert.equal(built.summary.skipped_count, 1, "the top-level summary counts every subsection's skipped files");
  assertBuiltKeysServed(built, served, 'ESCALATIONS with a detailed row and a skipped file');

  const views = { queue_pending: wireDatum(7), open_in_history: wireDatum(9) };
  const subsectionViews = { queue_pending: wireDatum(3), open_in_history: wireDatum(4) };
  const overridden = escalationsPayload([{ project: 'dark-factory', rows: [row], views: subsectionViews }], { views });
  assert.deepEqual(overridden.views, views, 'the top-level views override is carried');
  assert.deepEqual(overridden.subsections[0].views, subsectionViews, 'the subsection views override is carried');
  assertBuiltKeysServed(overridden, served, 'ESCALATIONS with views overrides');
});

test("an /escalations payload's counts and views agree with the served ones for its one pending row", () => {
  const served = expandEscalations(payload('escalations_check_owner').ESCALATIONS);
  const servedQueue = served.subsections.find(subsection => subsection.kind === 'orchestrator');
  const servedRow = servedQueue.escalations[0];
  const row = escalationRow({
    id: servedRow.id,
    taskId: servedRow.task_id,
    level: servedRow.level,
    status: servedRow.status,
    summary: servedRow.summary,
    project: 'dark-factory',
  });
  const built = escalationsPayload([{ project: 'dark-factory', rows: [row] }]);
  const viewValues = views => Object.fromEntries(Object.entries(views).map(([name, datum]) => [name, datum.value]));

  for (const [where, builtPart, servedPart] of [
    ['ESCALATIONS', built, served],
    ['the orchestrator subsection', built.subsections[0], servedQueue],
  ]) {
    assert.deepEqual(builtPart.summary, servedPart.summary, `${where}.summary`);
    assert.deepEqual(viewValues(builtPart.views), viewValues(servedPart.views), `${where}.views`);
  }
});

test('a QUALITY series, a measured and a no-producer metric included, is built only with keys /quality serves', () => {
  const served = payload('quality_fresh').QUALITY;
  const measured = qualityMetric({
    kind: 'rate',
    points: [0, 1, 0],
    headlineForm: 'rate',
    ewma: { line: [0.2, 0.25, 0.22], ucl: [0.4, 0.4, 0.4] },
  });
  const unproduced = qualityMetric({ kind: 'count', points: [null, null, null], measuredSince: null });
  const built = qualityPayload({
    axis: [{}, { git_first_parent: false }, { late_claim: true }],
    metrics: { rejected: measured, reverts: unproduced },
  });
  const servedMetrics = served.value.metrics;

  assertSameKeys(wireDatum(null), served, 'the QUALITY Datum');
  assertBuiltKeysServed(built, served.value, 'QUALITY.value');
  assertSameKeys(built, served.value, 'QUALITY.value');
  assertSameKeys(built.axis[0], served.value.axis[0], 'QUALITY.value.axis[0]');
  const servedOffLine = served.value.axis.find(point => point.git_first_parent === false);
  const servedLate = served.value.axis.find(point => point.late_claim === true);
  assert.ok(servedOffLine && servedLate, 'this check expects quality_fresh to serve an off-first-parent landing and a late claim');
  assertSameKeys(built.axis[1], servedOffLine, 'an off-first-parent axis point');
  assertSameKeys(built.axis[2], servedLate, 'a late-claim axis point');
  for (const [id, metric] of Object.entries(built.metrics)) {
    assertSameKeys(metric, servedMetrics[id], `QUALITY.value.metrics.${id}`);
    assertSameKeys(metric.rule, servedMetrics[id].rule, `QUALITY.value.metrics.${id}.rule`);
    assertSameKeys(metric.headline, servedMetrics[id].headline, `QUALITY.value.metrics.${id}.headline`);
  }
  assertSameKeys(measured.headline.value, servedMetrics.rejected.headline.value, 'a measured headline value');
  assert.equal(servedMetrics.reverts.rule.measured_since, null, 'this check expects reverts to have no producer');
  assert.equal(unproduced.headline.state, servedMetrics.reverts.headline.state);
});

test('a whole /quality body, its cost model and a before/after comparison are built with exactly the keys /quality serves', () => {
  const served = payload('quality_alarm_explained');
  const [servedComparison] = served.QUALITY.value.before_after;
  const comparison = qualityComparison({ markerId: 'routing:reviewer_comprehensive:1', metric: 'rejected', state: 'not_yet' });
  const body = qualityBody({
    quality: qualityPayload({ axis: [{}], metrics: {}, costModel: { reference_cost_100: 1.5 }, beforeAfter: [comparison] }),
  });

  assertSameKeys(body, served, 'the /quality body');
  assertSameKeys(body.WINDOW, served.WINDOW, 'the /quality WINDOW echo');
  assertSameKeys(body.QUALITY_SNAPSHOTS, served.QUALITY_SNAPSHOTS, 'the QUALITY_SNAPSHOTS Datum');
  assert.equal(body.QUALITY_SNAPSHOTS.state, served.QUALITY_SNAPSHOTS.state);
  assertSameKeys(body.QUALITY.value.cost_model, served.QUALITY.value.cost_model, 'QUALITY.value.cost_model');
  assert.ok(servedComparison, 'this check expects quality_alarm_explained to serve a before/after comparison');
  assertSameKeys(comparison, servedComparison, 'QUALITY.value.before_after[0]');
  assert.equal(comparison.state, servedComparison.state);
});

// No boundary scenario serves a module row yet (each one's modules is []), so
// qualityModuleRow is held to quality_series.py::ModuleRow.to_wire's field
// list only; this pins that the builder's keys stay that one list.
test('a module row is built with the seven keys ModuleRow.to_wire serves', () => {
  assert.deepEqual(Object.keys(qualityModuleRow({ module: 'dashboard' })).sort(), [
    'allocated_lines', 'allocated_usd', 'landings', 'module', 'ranked', 'tasks', 'usd_per_100_lines',
  ]);
});

test('a QUALITY_MARKERS stream and its derived marker are built with exactly the keys /quality serves', () => {
  const served = payload('quality_alarm_explained').QUALITY_MARKERS;
  const [servedMarker] = served.value.markers.filter(marker => marker.source.type === 'routing');
  const built = qualityMarkers([qualityMarker({ id: 'routing:reviewer_comprehensive:1', ordinal: 3 })]);

  assertSameKeys(wireDatum(null), served, 'the QUALITY_MARKERS Datum');
  assertSameKeys(built, served.value, 'QUALITY_MARKERS.value');
  assertSameKeys(built.prompt_coverage, served.value.prompt_coverage, 'QUALITY_MARKERS.value.prompt_coverage');
  assertSameKeys(built.markers[0], servedMarker, 'QUALITY_MARKERS.value.markers[0]');
  assertSameKeys(built.markers[0].source, servedMarker.source, 'QUALITY_MARKERS.value.markers[0].source');
});

test('a QUALITY_SNAPSHOTS series and its point are built with exactly the keys /quality serves', () => {
  const served = payload('quality_snapshots').QUALITY_SNAPSHOTS.value;
  const [servedPoint, servedNightly] = served.points;
  const built = qualitySnapshotPoint();

  assertSameKeys(qualitySnapshots([built]), served, 'QUALITY_SNAPSHOTS.value');
  assertSameKeys(qualitySnapshots([built]).pending, served.pending, 'QUALITY_SNAPSHOTS.value.pending');
  assertSameKeys(built, servedPoint, 'QUALITY_SNAPSHOTS.value.points[0]');
  for (const key of ['members', 'h14', 'cycles', 'diff']) {
    assertSameKeys(built[key], servedPoint[key], `QUALITY_SNAPSHOTS.value.points[0].${key}`);
  }
  assertSameKeys(built.members.rows[0], servedPoint.members.rows[0], 'QUALITY_SNAPSHOTS.value.points[0].members.rows[0]');
  // The default builder is a schema-3 nightly point, so its params are held to the served one's.
  assert.equal(servedNightly.baseline, false);
  assertBuiltKeysServed(built, servedNightly, 'QUALITY_SNAPSHOTS.value.points[1]');
});

test('the no-snapshot body is built as the unknown Datum a scan that found neither home serves', () => {
  const served = payload('quality_no_snapshot').QUALITY_SNAPSHOTS;
  const built = qualityBody({ quality: qualityPayload({ axis: [], metrics: {} }) }).QUALITY_SNAPSHOTS;

  assertSameKeys(built, served, 'the QUALITY_SNAPSHOTS Datum');
  assert.equal(built.state, served.state);
  assert.ok(built.reason.startsWith('no snapshot yet') && served.reason.startsWith('no snapshot yet'));
});
