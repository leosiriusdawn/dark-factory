// Builders for DF_DATA wire payloads: the shapes the dashboard's routes serve,
// for the render tests to seed through dom_harness.mjs::seedDashboardData.
// Pure: no window, no assertions. Where a shape depends on the client's own
// vocabulary or endpoint table, that is passed in rather than restated here.
//
// A builder may leave out a key the route serves, but never emit one it does
// not: boundary_wire_fixtures.test.mjs checks each builder against the bodies
// the real routes serve, so a server-side rename fails there instead of
// leaving the render tests green on a shape nothing serves.
//
// A helper module, not a test: the `*.test.mjs` glob skips it.

// The instant every built Datum was measured, and every receipt was served.
const WIRE_AS_OF = '2026-10-14T10:00:00+00:00';

// The five-key envelope data/datum.py::Datum.to_wire() emits; fresh unless
// overridden. datum.js::isDatum refuses anything missing a key.
export function wireDatum(value, overrides = {}) {
  return { value, as_of: WIRE_AS_OF, state: 'fresh', reason: null, freshness_bound_seconds: 60, ...overrides };
}

// data/census.py::TaskCensus.to_wire(): a count per status (absent ones 0),
// plus each view's and sub-view's sum, grouped by the vocabulary task_vocab.js
// publishes (`window.DF_TASK_VOCAB`).
export function taskCensus(counts, vocab) {
  const all = Object.fromEntries(vocab.MEMBERS.map(status => [status, counts[status] ?? 0]));
  const sum = statuses => statuses.reduce((n, status) => n + all[status], 0);
  const sums = groups => Object.fromEntries(Object.entries(groups).map(([key, statuses]) => [key, sum(statuses)]));
  return { counts: all, total: sum(vocab.MEMBERS), views: sums(vocab.VIEWS), sub_views: sums(vocab.SUB_VIEWS) };
}

// One TASKS_SNAPSHOT[project].rows entry as active_tasks.py::_build_task_row
// emits it, holding only the keys the render tests read.
export function taskRow(overrides = {}) {
  return {
    id: '42', project: 'p', title: 'TT', status: 'in-progress', agent: null, stranded: false, deps: [],
    created_at: '2026-10-14T09:00:00.000Z', created_at_source: 'stamped',
    ...overrides,
  };
}

// One TASKS_SNAPSHOT[project] entry: the five keys
// data/task_snapshot.py::TaskSnapshot.to_wire() emits, census and rows each a
// Datum measured at the same instant.
export function tasksSnapshotEntry(rows, census) {
  const inProgress = rows.filter(row => row.status === 'in-progress');
  const stranded = inProgress.filter(row => row.stranded).length;
  return {
    census: wireDatum(census),
    rows: wireDatum(rows),
    in_progress_live: inProgress.length - stranded,
    in_progress_stranded: stranded,
    skew_seconds: 0,
  };
}

// The body /api/v2/dashboard/tasks?terminal=<project> answers
// (api/tasks.py): the project's terminal window, a lower_bound Datum of `rows`
// under `key`, plus served_at. `key` is the client's
// DF_DATA_LOADER.ON_DEMAND_KEYS.terminal.key(project). No boundary payload
// exists for this route; the envelope and rows come from wireDatum and
// taskRow, which boundary_wire_fixtures.test.mjs already checks.
export function terminalWindowBody(key, rows) {
  return { [key]: wireDatum(rows, { state: 'lower_bound', reason: 'newest 200 terminal rows' }), served_at: WIRE_AS_OF };
}

// The body /api/v2/dashboard/task/<project>/T-<id> answers
// (api/task_prose.py::_response_for): data/tasks.py::TaskProse.to_wire() under
// `key`, the client's DF_DATA_LOADER.ON_DEMAND_KEYS.taskProse.key(uid).
export function taskProseBody(key, { description, details }) {
  return { [key]: { description, details } };
}

// The endpoint data.js polls for `key`, as the key its receipt is filed under,
// and the spec that endpoint's row declares for `key`. `loader` is data.js's
// `window.DF_DATA_LOADER`, whose endpoint table is the one source of both.
export function servingEndpoint(loader, key, win = '24h') {
  const served = Object.entries(loader.endpointsFor(win)).find(([, keySpecs]) => key in keySpecs);
  if (!served) throw new Error(`data.js polls no endpoint that serves ${key}`);
  const [url, keySpecs] = served;
  return { stateKey: loader.pollKey(url), spec: keySpecs[key] };
}

// Every DF_DATA key some endpoint data.js polls at window `win` serves.
export function everyPolledKey(loader, win = '24h') {
  return Object.values(loader.endpointsFor(win)).flatMap(keySpecs => Object.keys(keySpecs));
}

// The __receipt entries a poll records for the endpoints serving `keys`,
// received now so nothing reads as aged.
export function receiptsFor(loader, keys, win = '24h') {
  const receipt = { servedAt: WIRE_AS_OF, receivedAt: Date.now() };
  return Object.fromEntries(keys.map(key => [servingEndpoint(loader, key, win).stateKey, receipt]));
}

// `count` sample labels `stepMinutes` apart ending at WIRE_AS_OF, oldest first.
function sampleLabels(count, stepMinutes = 60) {
  const newest = Date.parse(WIRE_AS_OF);
  return Array.from({ length: count }, (_, i) => new Date(newest - (count - 1 - i) * stepMinutes * 60_000).toISOString());
}

// The aggregate burndown block, as data/redux_api.py::shape_burndown serves
// BURNDOWN; burndownProjectBlock below builds a BURNDOWN_BY_PROJECT entry from
// it. It holds:
//   - `sampleCount` labels;
//   - a non-empty series per census member, so every band draws;
//   - the `latest` and `forecast` Datums;
//   - the parity verdict's fields. Only the aggregate block names the
//     breaching `projects`; leave them out for a per-project block.
// `series(memberIndex, sampleIndex)` gives each column's values (default: the constant memberIndex + 1).
export function burndownBlock(vocab, sampleCount, { alarm, cap, peak, breachCount, projects }, { series = memberIndex => memberIndex + 1 } = {}) {
  const labels = sampleLabels(sampleCount);
  const columns = Object.fromEntries(
    Object.values(vocab.SERIES_KEYS).map((key, i) => [key, labels.map((_, j) => series(i, j))]),
  );
  const counts = Object.fromEntries(Object.entries(columns).map(([key, values]) => [key, values.at(-1)]));
  return {
    labels,
    ...columns,
    latest: wireDatum({ counts, completed: 0, velocity: 0, window_days: 1 }),
    forecast: wireDatum({ forecast_low: 1, forecast_high: 2 }),
    parity_alarm: alarm,
    parity_cap: cap,
    parity_peak: peak,
    parity_breach_count: breachCount,
    ...(projects === undefined ? {} : { parity_projects: projects }),
  };
}

// One BURNDOWN_BY_PROJECT entry: burndownBlock's series, Datums and parity
// fields, with its label row sent as label_spans over an aggregate block of
// `unionSampleCount` labels. Both rows end at WIRE_AS_OF, so the project's
// `sampleCount` labels are the union's newest ones: one span over its tail.
// `held` is the follow-up held count, served only as latest.value.counts.held
// (null: no holder minted); the aggregate block carries none.
// `series` passes through to burndownBlock; `completedPerDay` ({labels, values}) is served as completed_per_day only when given.
export function burndownProjectBlock(vocab, sampleCount, unionSampleCount, verdict, { held = null, series, completedPerDay } = {}) {
  const { labels, latest, ...block } = burndownBlock(vocab, sampleCount, verdict, series === undefined ? {} : { series });
  return {
    ...block,
    latest: { ...latest, value: { ...latest.value, counts: { ...latest.value.counts, held } } },
    label_spans: [[unionSampleCount - labels.length, unionSampleCount]],
    ...(completedPerDay === undefined ? {} : { completed_per_day: completedPerDay }),
  };
}

// One open escalation, as data/escalation_analytics.py::_lifespan_block lists
// it. `pinnedTaskIds` is the escalation server's pins annotation: omit it for a
// record whose annotation is unknown, and the item carries neither pins key;
// otherwise pins_recovery is whether it pins any task, derived as the server
// derives it.
export function openEscalationItem({ id, taskId, level = 1, ageSecs = 3600, breach6h = false, pinnedTaskIds }) {
  const item = { id, task_id: taskId, level, age_secs: ageSecs, breach_6h: breach6h };
  if (pinnedTaskIds === undefined) return item;
  return { ...item, pins_recovery: pinnedTaskIds.length > 0, pins_recovery_task_ids: pinnedTaskIds };
}

// The ESCALATION_ANALYTICS payload, one per_project entry per
// `{project, openItems, origin?, workflow?, samples?, lifespan?, terminal?,
// views?}`, carrying `regimeMarkers` ({date, label, tasks}, as
// data/escalation_analytics.py::load_regime_markers serves them). Origin and
// workflow blocks default to empty and lifespan samples to none, so those
// panels render their empty states; no escalation is terminal. `lifespan` is
// merged over the lifespan block's defaults (e.g. percentiles_by_level, or the
// render-when-present triage_segments). `views` (per project and top level)
// are the corpus views, data/escalation_corpus.py::views_over, emitted only
// when given.
export function escalationAnalytics(projects, {
  regimeMarkers = [], views, parseFailures = 0, generatedAt = WIRE_AS_OF,
} = {}) {
  const body = {
    generated_at: generatedAt,
    parse_failures: parseFailures,
    regime_markers: regimeMarkers,
    per_project: projects.map(({
      project, openItems = [], origin = {}, workflow = {}, samples = [], lifespan = {}, terminal = 0, views: projectViews,
    }) => {
      const entry = {
        project,
        origin,
        lifespan: {
          percentiles_by_level: {},
          l1_to_l2_promotion: { count: 0, p50_secs: null, p90_secs: null },
          samples,
          open_items: openItems,
          ...lifespan,
        },
        workflow,
        terminal,
      };
      return projectViews === undefined ? entry : { ...entry, views: projectViews };
    }),
  };
  return views === undefined ? body : { ...body, views };
}

// One ESCALATIONS row, as data/redux_api.py::shape_escalations builds it and
// DF_DATA holds it (the served bytes are compact; escalations_wire.js expands them):
// the rendered record fields (_ESCALATION_ROW_FIELDS) plus its task card
// `task`; never `detail`, which the sidebar reads on demand, nor
// `project_root`. `deliveredCheckOwner` is emitted only when given, so leaving
// it out is real absence (a record written before task 7514), not an
// undefined-valued key; pass null for a record that has the key but no owner.
// The other optional record fields (timestamp, agentRole, worktree,
// workflowState, suggestedAction, resolution) are emitted only when given too.
export function escalationRow({
  id, taskId, level = 2, status = 'pending', severity = 'critical', category = 'dependency_capability',
  summary, dedupeCount = 0, project, deliveredCheckOwner, task,
  timestamp, agentRole, worktree, workflowState, suggestedAction, resolution,
}) {
  const optional = {
    timestamp,
    agent_role: agentRole,
    worktree,
    workflow_state: workflowState,
    suggested_action: suggestedAction,
    resolution,
    delivered_check_owner: deliveredCheckOwner,
  };
  const given = Object.fromEntries(Object.entries(optional).filter(([, value]) => value !== undefined));
  return {
    id,
    task_id: taskId,
    level,
    status,
    severity,
    category,
    summary,
    dedupe_count: dedupeCount,
    project,
    task: task ?? wireDatum({ id: Number(taskId), title: `task ${taskId}`, status: 'blocked' }),
    ...given,
  };
}

const ESCALATION_LEVELS = [0, 1, 2];
const ESCALATION_STATUSES = ['pending', 'resolved', 'dismissed'];

// data/escalations.py::_bucket's counts over `rows`, beside the number of
// unreadable queue files skipped.
function escalationSummary(rows, skippedCount) {
  const tally = (keys, field) => Object.fromEntries(keys.map(key => [key, rows.filter(row => row[field] === key).length]));
  return { by_level: tally(ESCALATION_LEVELS, 'level'), by_status: tally(ESCALATION_STATUSES, 'status'), skipped_count: skippedCount };
}

// The corpus views over `rows` with nothing archived: every pending row is
// both in the live queue and open in history.
function escalationViews(rows) {
  const pending = rows.filter(row => row.status === 'pending').length;
  return { queue_pending: wireDatum(pending), open_in_history: wireDatum(pending) };
}

// The ESCALATIONS payload, as data/redux_api.py::shape_escalations builds it
// and DF_DATA holds it once the compact wire is expanded:
// one orchestrator subsection per `{project, rows, skipped?, views?}`, and
// every count and view computed from the rows unless `views` overrides them.
// `skipped` lists the queue's unreadable files ({path, error}), counted by
// summary.skipped_count. Those counts re-derive the server's;
// boundary_wire_fixtures.test.mjs checks them against a served body only for
// one pending row, so rows the server counts differently (archived,
// non-pending) are not covered.
export function escalationsPayload(subsections, { views } = {}) {
  const allRows = subsections.flatMap(({ rows }) => rows);
  const allSkipped = subsections.reduce((n, { skipped = [] }) => n + skipped.length, 0);
  return {
    subsections: subsections.map(({ project, rows, skipped = [], views: subsectionViews }) => ({
      id: project,
      label: project,
      kind: 'orchestrator',
      escalations: rows,
      skipped,
      summary: escalationSummary(rows, skipped.length),
      views: subsectionViews ?? escalationViews(rows),
    })),
    summary: escalationSummary(allRows, allSkipped),
    views: views ?? escalationViews(allRows),
  };
}

// A measured window that exercised no deep chain, as redux_api.py::_shape_chains
// serves shared/src/shared/chain_telemetry.py::ChainTelemetry(): no buckets, and
// both rates null, never 0.
export function noDeepChains() {
  return {
    histogram: [],
    deep_verifies: 0,
    deep_failures: 0,
    deep_fail_rate: null,
    items_landed_via_chain: 0,
    items_landed_per_deep_verify: null,
    excluded_legacy_depth: 0,
  };
}

// The unknown triad data/datum.py::unknown_datum emits, for a runs.db that
// could not be read.
function unreadWireDatum(reason) {
  return wireDatum(null, { as_of: null, state: 'unknown', reason });
}

// The family mergeQueueBlock serves an outcome label its outcomeFamilies leaves
// out: a member family, so a test that names no family draws no retired mark.
export const OUTCOME_FAMILY_DEFAULT = 'terminal_success';

// One MERGE_QUEUE[project] block, as data/redux_api.py::shape_merge_queue
// serves it: a measured, empty queue whose depth series holds `buckets` labels
// ending at WIRE_AS_OF, `bucketMinutes` apart (hourly when null), every count
// zero but the newest. Its landing rate counts each point over `trailingMinutes` (null names
// no trailing window): `rates` per point at labels spaced like the depth's, or,
// when null, 1/day at each depth label, and serves `meanPerDay` as the window mean
// the server counted over the whole window. `outcomes` counts the window's untimed
// attempts by outcome; `outcomeFamilies` names a label's served family
// (outcome_colors.py::family_of's value, or 'retired' for a code no OutcomeKind
// member names), and a label it leaves out is served OUTCOME_FAMILY_DEFAULT.
// With `unread`, the project's runs.db could not be read,
// so its depth, landing rate and attempts are unknown. With `noRunsDb`, the
// project has no runs.db file at all: it is served runs_db_present false, its
// depth, landing rate and attempts unknown saying so. `chains` is the window's
// deep-chain telemetry as redux_api.py::_shape_chains serves it; when null, a
// measured window with no deep chains (noDeepChains()). With `unread` or
// `noRunsDb` it is unknown, as the depth is. `active`, `recent` and `metrics`
// are served as given, and so are `trainEvents` (mergeTrainEvent rows). `verifyingNow` is the live probe's verifying_now wire
// Datum (verifyingNowValue below); the block carries the key ONLY when it is
// given, so a test that has no reason to name the live reading leaves it out.
export function mergeQueueBlock({
  bucketMinutes = null, buckets = 3, trailingMinutes = 1440, rates = null, meanPerDay = 1, outcomes = {},
  outcomeFamilies = {}, unread = false, noRunsDb = false, active = [], recent = [], metrics = {}, chains = null,
  verifyingNow = undefined, trainEvents = [], verifies = null,
} = {}) {
  const labels = sampleLabels(buckets, bucketMinutes ?? 60);
  const rateLabels = rates ? sampleLabels(rates.length, bucketMinutes ?? 60) : labels;
  const outcomeLabels = Object.keys(outcomes);
  const outcomeValues = outcomeLabels.map(label => outcomes[label]);
  const attempts = outcomeValues.reduce((sum, n) => sum + n, 0);
  const unreadReason = noRunsDb
    ? 'no runs.db file exists for this project'
    : 'the merge_attempt events could not be read from runs.db';
  unread = unread || noRunsDb;
  return {
    depth: unread
      ? unreadWireDatum(unreadReason)
      : wireDatum({ labels, values: labels.map((_, i) => (i === buckets - 1 ? 1 : 0)) }),
    landing_rate: unread
      ? unreadWireDatum(unreadReason)
      : wireDatum({
        labels: rateLabels, values: rates ?? labels.map(() => 1),
        trailing_minutes: trailingMinutes, window_mean_per_day: meanPerDay,
      }),
    attempts: unread
      ? unreadWireDatum(unreadReason)
      : wireDatum({
        outcomes: {
          labels: outcomeLabels, values: outcomeValues, colors: outcomeLabels.map(() => '#888888'),
          families: outcomeLabels.map(label => outcomeFamilies[label] ?? OUTCOME_FAMILY_DEFAULT),
        },
        latency: { p50: null, p95: null, p99: null, mean_ms: null, with_duration: 0, without_duration: attempts },
      }),
    recent,
    active,
    recent_total: wireDatum(0),
    in_queue: wireDatum(0),
    live_probe_configured: true,
    runs_db_present: !noRunsDb,
    active_spark: { labels: [], values: [] },
    halt: { offline: true },
    train_events: trainEvents,
    train_throughput: wireDatum({}),
    chains: unread ? unreadWireDatum(unreadReason) : wireDatum(chains ?? noDeepChains()),
    verifies: unread ? unreadWireDatum(unreadReason) : wireDatum(verifies ?? recentVerifiesValue()),
    metrics,
    ...(verifyingNow === undefined ? {} : { verifying_now: verifyingNow }),
  };
}

// ── verifies: the Recent verifies list ──
// Each builder emits exactly the keys
// dashboard/src/dashboard/data/merge_verifies.py::verifies_wire emits.

// One served merge_verify row; `members_reading` a merge_verifies.py::MembersReading value.
export function mergeVerifyRow({
  taskId = '1', timestamp = WIRE_AS_OF, runner = 'verify-a', passed = true, durationMs = 600000,
  runnerReason = 'prefer_remote_free', baseRelation = 'main', chainItems = 1, deep = false,
  members = ['1'], membersReading = 'recorded', chainId = null,
} = {}) {
  return {
    task_id: taskId, timestamp, runner, passed, duration_ms: durationMs,
    runner_reason: runnerReason, base_relation: baseRelation, chain_items: chainItems, deep,
    members, members_reading: membersReading, chain_id: chainId,
  };
}

// One served merge_verify_cancelled row.
export function verifyCancelRow({
  taskId = '1', timestamp = WIRE_AS_OF, cause = 'cascade', elapsedMs = 120000, fraction = 0.2,
  host = 'verify-a',
} = {}) {
  return { task_id: taskId, timestamp, cause, elapsed_ms: elapsedMs, fraction, host };
}

// One served verdict_voided row.
export function verdictVoidRow({
  taskId = '1', timestamp = WIRE_AS_OF, itemCommit = 'c'.repeat(40), killerSite = 'head_failed',
  verifyElapsedMs = null, chainId = null,
} = {}) {
  return {
    task_id: taskId, timestamp, item_commit: itemCommit, killer_site: killerSite,
    verify_elapsed_ms: verifyElapsedMs, chain_id: chainId,
  };
}

// The served verifies value; each total defaults to its row count.
export function recentVerifiesValue({
  rows = [], total = rows.length, cancelled = [], cancelledTotal = cancelled.length,
  voided = [], voidedTotal = voided.length,
} = {}) {
  return {
    rows, total,
    cancelled: { rows: cancelled, total: cancelledTotal },
    voided: { rows: voided, total: voidedTotal },
  };
}

// ── verifying_now: the live "Verifying now" reading ──
// Each builder emits exactly the keys its server source's to_wire emits, in
// dashboard/src/dashboard/data/merge_chains.py.

// merge_chains.py::ChainLink.to_wire; `flag` is a merge_chains.py::LinkFlag value.
export function chainLink(taskId, flag = 'live') {
  return { task_id: taskId, flag };
}

// merge_chains.py::Chain.to_wire: a reserved chain, its tip null while building.
export function chainOf({ ownerTaskId = '1', tip = null, secondsLeft = null, links = [] } = {}) {
  return { owner_task_id: ownerTaskId, tip, seconds_left: secondsLeft, links };
}

// merge_chains.py::VerifyRow.to_wire: one verify in flight, its instants ISO.
export function verifyRow({
  taskId = '1', kind = 'verify', host = 'verify-a', startedAt = WIRE_AS_OF, deadlineAt = WIRE_AS_OF,
  baseMainSha = null, chain = null,
} = {}) {
  return {
    task_id: taskId, kind, host, started_at: startedAt, deadline_at: deadlineAt,
    base_main_sha: baseMainSha, chain,
  };
}

// merge_chains.py::VerifyingNow.to_wire: the verifies, and the chains held without one.
export function verifyingNowValue({ verifies = [], held = [] } = {}) {
  return { verifies, held_without_verify: held };
}

// One MERGE_QUEUE[project].active row: data/merge_queue.py::_normalize_entry plus redux_api.py::shape_merge_queue's title Datum.
export function mergeActiveRow({ taskId = '1', state = 'queued' } = {}) {
  return { task_id: taskId, branch: `task/${taskId}`, state, age_secs: 60, position: 1, waiter_alive: true, title: wireDatum(`task ${taskId}`) };
}

// One MERGE_QUEUE[project].train_events row, the keys data/merge_queue.py::recent_train_events
// serves: `badge` a merge_queue.py::TrainEventBadge value, `detail` merge_queue.py::train_event_detail's text.
export function mergeTrainEvent({
  eventType = 'train_started', badge = 'info', detail = '—', taskId = '1', trainId = 'train-1',
} = {}) {
  return {
    task_id: taskId, run_id: `run-${taskId}`, event_type: eventType, timestamp: WIRE_AS_OF,
    data: { train_id: trainId }, badge, detail,
  };
}

// One MERGE_QUEUE[project].recent row: data/merge_queue.py::recent_merges plus redux_api.py::shape_merge_queue's title Datum.
export function mergeRecentRow({ taskId = '1', outcome = 'done' } = {}) {
  return { task_id: taskId, run_id: `run-${taskId}`, outcome, duration_ms: 1200, timestamp: WIRE_AS_OF, title: wireDatum(`task ${taskId}`) };
}

// SCHEDULER as DF_DATA holds it once data.js has expanded /scheduler's compact
// wire: the keys data.js seeds it with, every project in `offlineProjects`
// listed offline, nothing paused.
export function schedulerSnapshot({ offlineProjects = [], rows = [], modules = [] } = {}) {
  return {
    rows,
    modules,
    pin_queue: [],
    events_by_task: {},
    snapshot_at: WIRE_AS_OF,
    offline: offlineProjects.length > 0,
    offline_projects: offlineProjects,
    paused: false,
    paused_projects: [],
  };
}

// One SCHEDULER row: the modules task `taskId` of `project` declares it locks.
export function schedulerLockRow({ project, taskId, lockSet }) {
  return { project, task_id: taskId, lock_set: lockSet };
}

// One SCHEDULER.modules entry: who holds `path` in `project`, and who has it
// parked. Every lock field is null unless given, which reads as a free module.
export function schedulerModule({
  project, path, holder = null, holderProject = null, holders = holder ? [holder] : [],
  atHolderLimit = Boolean(holder), parkedBy = null, parkedOwnerLive = null,
}) {
  return {
    project, path, holder, holder_project: holderProject, holders, at_holder_limit: atHolderLimit,
    parked_by: parkedBy, parked_owner_live: parkedOwnerLive,
  };
}

// One ORCHESTRATORS row, as data/redux_api.py::shape_orchestrators serves it.
// offline, degraded, error, started and last_update are emitted only when
// given, so a caller that names none builds the bare three-key row.
export function orchestratorRow({ pid, project, running, offline, degraded, error, started, lastUpdate }) {
  const optional = { offline, degraded, error, started, last_update: lastUpdate };
  return {
    pid,
    project,
    running,
    ...Object.fromEntries(Object.entries(optional).filter(([, value]) => value !== undefined)),
  };
}

// One PROJECTS row, as /orchestrators serves it.
export function projectRow(id) {
  return { id, name: id };
}

// One PERFORMANCE[label] entry, as data/redux_api.py::shape_performance serves
// it: the project's cards Datum beside the keys
// data/performance.py::PerformanceHistory.to_wire() emits, every series on the
// one history_labels axis. A series left out is 0 at every hour.
export function performanceEntry({ cards, labels = [], p50, p95, onePass, escalation } = {}) {
  const series = values => values ?? labels.map(() => 0);
  return {
    cards,
    history_labels: labels,
    time_centiles_history: { p50: series(p50), p95: series(p95) },
    one_pass_history: { values: series(onePass) },
    escalation_history: { values: series(escalation) },
  };
}

// The MEMORY_OPS block, as data/redux_api.py::shape_memory_graphs serves it:
// the hourly reads/writes/other series on `labels`, their per-hour `total`,
// `byOperation` ([label, count] pairs) as by_operation rows, and the two
// readings that function derives: `totals`, the window's sums, and
// `newest_hour_total`, the newest hour's total. With `unmeasured` (the reason
// the window could not be read) every series is empty and both readings are
// the unknown triad, as an unread write journal serves them.
export function memoryOps({ labels = [], reads = [], writes = [], other = [], byOperation = [], unmeasured } = {}) {
  if (unmeasured !== undefined) {
    return {
      labels: [], reads: [], writes: [], other: [], total: [], by_operation: [],
      totals: unreadWireDatum(unmeasured),
      newest_hour_total: unreadWireDatum(unmeasured),
    };
  }
  const total = reads.map((read, i) => read + writes[i] + other[i]);
  const sum = values => values.reduce((n, value) => n + value, 0);
  const totals = { reads: sum(reads), writes: sum(writes), other: sum(other) };
  return {
    labels,
    reads,
    writes,
    other,
    total,
    by_operation: byOperation.map(([label, value]) => ({ label, value })),
    totals: wireDatum({ ...totals, total: totals.reads + totals.writes + totals.other }),
    newest_hour_total: wireDatum(total.length > 0 ? total.at(-1) : null),
  };
}

// COSTS.provider_health, as data/provider_health.py::read_api_error_series
// serves it, over `peakRate.length` 10-minute buckets ending at WIRE_AS_OF,
// oldest first: each bucket's 5xx count, peak recorded failure rate (null for
// a bucket with no row) and degraded flag.
// No boundary scenario serves a non-null COSTS.provider_health, so
// test_app.py::test_the_strip_reads_the_provider_health_series_costs_serves
// checks this builder against the series /costs serves.
export function providerHealthSeries({ failures, peakRate, degraded }) {
  return { bucket_secs: 600, hours: 24, failures, peak_rate: peakRate, degraded };
}

// The COSTS payload, as data/redux_api.py::shape_costs serves it: a summary
// carrying `today`, `runs` and `deltaPct` (total is `trend`'s sum; no tokens,
// p95 or delta hint), the per-group lists empty, `trend` (one value per day)
// on day labels ending at WIRE_AS_OF's day, and an empty model x role rollup.
// `providerHealth` ({failures, peakRate, degraded}, per bucket) builds the
// provider-health series; without it the payload serves the unread null.
export function costsPayload({ today = 0, runs = 0, deltaPct = null, trend = [], providerHealth = null } = {}) {
  return {
    summary: {
      total: trend.reduce((n, value) => n + value, 0),
      runs,
      today,
      tokens: null,
      p95_run_cost: null,
      delta_pct: deltaPct,
      delta_hint: null,
    },
    by_project: [],
    by_account: [],
    by_role: [],
    trend: { labels: sampleLabels(trend.length, 24 * 60).map(label => label.slice(0, 10)), values: trend },
    events: [],
    by_model_role: { rows: [], turn_cap_saturation: {} },
    provider_health: providerHealth === null ? null : providerHealthSeries(providerHealth),
  };
}

// memoryStatus below is not yet checked by boundary_wire_fixtures.test.mjs: no
// boundary payload serves MEMORY_STATUS.

// The value memory.py::write_queue_datum serves for a reachable queue: the
// claimable and dead counts, the rows waiting on an operator, the oldest
// pending row's age, and the network paths that failed before one answered.
export function writeQueueValue({
  pending = 0, retry = 0, parked = 0, dead = 0, awaitingOperator = 0, oldestPendingAgeSeconds = null,
} = {}) {
  return {
    pending, retry, parked, dead,
    awaiting_operator: awaitingOperator,
    oldest_pending_age_seconds: oldestPendingAgeSeconds,
    failed_paths: [],
  };
}

// The MEMORY_STATUS block, as data/redux_api.py::shape_memory serves it.
// `graphiti` and `mem0` override their store's fields, an `error` among them
// only when given. `queue` is the queue.stats Datum (by default a fresh
// writeQueueValue()), `wal` the _shape_wal_status block (by default ok over
// no rows). offline and error are emitted only when given; the route's
// offline branch also serves both stores unmeasured and no uptime, which a
// caller passes in itself.
export function memoryStatus({
  graphiti = {}, mem0 = {}, queue, wal, uptimeSeconds = null, startedAt = null, offline, error,
} = {}) {
  const series = () => ({ labels: [], values: [] });
  return {
    graphiti: { connected: null, node_count: 0, edge_count: 0, episode_count: 0, spark: series(), ...graphiti },
    mem0: { connected: null, memory_count: 0, spark: series(), ...mem0 },
    queue: { stats: queue ?? wireDatum(writeQueueValue()), spark: series() },
    projects: {},
    wal: wal ?? { status: 'ok', reason: null, rows: [] },
    uptime_seconds: uptimeSeconds,
    started_at: startedAt,
    ...(offline === undefined ? {} : { offline }),
    ...(error === undefined ? {} : { error }),
  };
}

// The MEMORY_EVALS builders below are not yet checked by
// boundary_wire_fixtures.test.mjs: no boundary payload serves MEMORY_EVALS.

// One open escalation, as data/memory_evals.py::_escalation_projection projects
// it onto a verdict entry, the storm banner or unmatched_escalations.
export function memoryEvalEscalation(id, overrides = {}) {
  return {
    id,
    summary: 'memory-eval regression',
    severity: 'blocking',
    level: 1,
    created_at: WIRE_AS_OF,
    dedupe_fingerprint: `fp-${id}`,
    ...overrides,
  };
}

// The run axis memoryEvalCard gives an eval unless told otherwise: one stamp
// per run, oldest first, as data/memory_evals.py::_build_eval emits run_stamps.
export const MEMORY_EVAL_RUN_STAMPS = ['20260704T031500Z', '20260705T031500Z'];

// One metric row, as data/memory_evals.py::_build_metric_row emits it: one
// unjudged, unlinked verdict entry unless overridden. Its trend values are
// index-aligned to its eval's run_stamps.
export function memoryEvalMetric(overrides = {}) {
  return {
    metric_id: 'canonical-in-top-5',
    kind: 'proportion',
    rule_kind: 'proportion',
    current_value: 0.9,
    n: 30,
    denominator: 30,
    direction: 'lower_is_worse',
    trend: { values: [0.9, 0.9] },
    value: null,
    limit_ref: null,
    run_stamp: null,
    verdicts: [memoryEvalVerdict()],
    ...overrides,
  };
}

// One entry of a metric row's `verdicts`, as data/memory_evals.py::_verdict_fields
// emits it: item-less, unjudged and unlinked unless overridden. A quiet item
// entry omits verdict_detail and fingerprint; delete them to build one.
export function memoryEvalVerdict(overrides = {}) {
  return {
    item: null,
    verdict: null,
    verdict_detail: null,
    fingerprint: null,
    escalation: null,
    parity: 'unjudged',
    ...overrides,
  };
}

// One eval card, as data/memory_evals.py::_build_eval emits it, over the run
// axis `runStamps`: fresh, untruncated, with no limits artifact.
// memoryEvalsPayload copies the run's storm_escape onto it.
export function memoryEvalCard(evalId, metrics, runStamps = MEMORY_EVAL_RUN_STAMPS) {
  return {
    eval_id: evalId,
    latest_run_stamp: runStamps.at(-1) ?? null,
    latest_run_age_seconds: 3600,
    stale: false,
    limits: null,
    storm_escape: null,
    run_stamps: runStamps,
    run_count: runStamps.length,
    runs_on_disk: runStamps.length,
    truncated: false,
    corpus: null,
    metrics,
  };
}

// One per-eval limits provenance block, as data/memory_evals.py::_read_limits
// emits it: each of _LIMITS_PROVENANCE_KEYS read off the artifact (here the
// committed e1-retrieval-health exemplar's values, stamped at the latest run
// of MEMORY_EVAL_RUN_STAMPS), plus stale_for_latest_run.
export function memoryEvalLimits(overrides = {}) {
  return {
    alpha: 0.002777777777777778,
    false_alarm_budget: 1.0,
    runs_per_quarter: 90,
    min_samples: 10,
    baseline_window: 3,
    baseline_run_stamps: ['20260701T031500Z', '20260702T031500Z', '20260703T031500Z'],
    grandfather_set_hash: 'f8c46981970a2cc2265806d08e9705ecceb66889e30476dcba0921a45a05dec5',
    run_stamp: MEMORY_EVAL_RUN_STAMPS.at(-1),
    generator: 'shared.memory_eval_limits',
    stale_for_latest_run: false,
    ...overrides,
  };
}

// One artifact issue, as data/memory_evals.py::_issue records it: its kind,
// the eval and path it locates, and its detail.
export function memoryEvalIssue(overrides = {}) {
  return {
    kind: 'missing_limits',
    eval_id: 'e1-retrieval-health',
    path: '/memory-evals/e1-retrieval-health/limits-current.json',
    detail: 'e1-retrieval-health has metrics runs but no limits artifact',
    ...overrides,
  };
}

// One unmatched_escalations entry, as
// data/memory_evals.py::_unmatched_projection emits it: the escalation's
// projection plus the reason no metric row links it.
export function memoryEvalUnmatched(id, reason) {
  return { ...memoryEvalEscalation(id), reason };
}

// The MEMORY_EVALS payload, as data/redux_api.py::shape_memory_evals serves it,
// with no artifact issues unless `issues` lists some (issue_count counts
// them). Each card carries the run-scoped storm_escape, as
// data/memory_evals.py::_build_payload hands every card the top-level block.
export function memoryEvalsPayload({
  evals, storm_escape = null, unmatched_escalations = [], escalation_queue = 'reconciliation',
  root_present = true, issues = [], generated_at = WIRE_AS_OF,
}) {
  return {
    generated_at,
    root_present,
    storm_escape,
    evals: evals.map(card => ({ ...card, storm_escape })),
    issues,
    issue_count: issues.length,
    unmatched_escalations,
    escalation_queue,
  };
}

// The QUALITY value and its metrics, as
// dashboard/src/dashboard/data/quality_series.py::QualitySeries.to_wire serves
// them; that method owns the shape.

const NO_GIT_DISAGREEMENT = { off_first_parent: 0, merges_without_landing: 0, late_claims: 0, disagreement: 0 };
const NO_COST_MODEL = { a: null, b: null, reference_cost_100: null, residual_median: null, state: null };
const NO_BASELINE = { p0: null, state: null, since_ordinal: null };

// One axis point per entry of `axis`, ordinals 0, 1, ... landing an hour apart
// and ending at WIRE_AS_OF; each entry overrides its point's fields, so `{}` is
// a first-parent, first-claim landing. A unit is its merge sha, or for a late
// claim its own unit of one, unless the entry names it. Like the route, a point
// carries unit_id only when the unit is not its merge sha, git_first_parent
// only when false and late_claim only when true: an absent key reads as the
// plain landing's value.
function qualityAxis(axis) {
  const landedAt = sampleLabels(axis.length);
  return axis.map((overrides, ordinal) => {
    const { unit_id: unitId, git_first_parent: firstParent = true, late_claim: lateClaim = false, ...fields } = overrides;
    const point = {
      ordinal,
      merge_sha: `sha-${ordinal}`,
      task_id: String(1000 + ordinal),
      landed_at: landedAt[ordinal],
      ...fields,
    };
    const unit = unitId ?? (lateClaim ? `${point.merge_sha}:${point.task_id}` : point.merge_sha);
    return {
      ...point,
      ...(unit === point.merge_sha ? {} : { unit_id: unit }),
      ...(firstParent ? {} : { git_first_parent: false }),
      ...(lateClaim ? { late_claim: true } : {}),
    };
  });
}

// A measured headline over the non-null `points`: a rate's k events of n, or a
// count's or a cost's centre. The band is a placeholder around the figure.
function qualityHeadline(kind, points, form) {
  const measured = points.filter(x => x !== null);
  const total = measured.reduce((sum, x) => sum + x, 0);
  const value = measured.length === 0 ? 0 : total / measured.length;
  return wireDatum({
    form,
    n: measured.length,
    k: kind === 'rate' ? total : null,
    value,
    lo: Math.max(0, value - 0.1),
    hi: kind === 'rate' ? Math.min(1, value + 0.1) : value + 0.1,
  });
}

// One QUALITY.metrics[id] entry with one point per landing. A null
// `measuredSince` is the no-producer state (INV-13): its rule names no start
// and its headline is unknown, saying so. The rolling band is unmeasured
// (null) at every point unless `rolling` is given, and there is no control
// chart unless `ewma`, `alarms` or `baseline` are given.
export function qualityMetric({
  kind = 'rate',
  points,
  headlineForm = kind === 'rate' ? 'rate' : kind === 'cost' ? 'median' : 'mean',
  measuredSince = WIRE_AS_OF,
  source = 'rejections',
  unit = kind === 'rate' ? 'share' : kind === 'cost' ? 'usd' : 'per landing',
  rolling = null,
  ewma = null,
  alarms = [],
  baseline = NO_BASELINE,
}) {
  const unmeasured = points.map(() => null);
  return {
    kind,
    rule: {
      counts: `${source} events`,
      excludes: `landings before the first ${source}`,
      population: 'landings',
      window_landings: 100,
      measured_since: measuredSince,
      source,
    },
    unit,
    points,
    rolling: rolling ?? { center: unmeasured, lo: unmeasured, hi: unmeasured, n: points.map(() => 0) },
    ewma,
    alarms,
    baseline,
    headline: measuredSince === null
      ? unreadWireDatum(`no producer has written here: runs.db ${source} has recorded nothing for this project`)
      : qualityHeadline(kind, points, headlineForm),
  };
}

// The QUALITY Datum's value: `axis` as qualityAxis builds it, `metrics` keyed
// by metric id (each from qualityMetric, one point per axis entry), and a git
// cross-check that disagrees nowhere unless `gitCheck` is given. No cost model
// is in force unless `costModel` names some of its fields, and there are no
// module rows (qualityModuleRow) or before/after comparisons
// (qualityComparison) unless they are given.
export function qualityPayload({
  axis, metrics, gitCheck = NO_GIT_DISAGREEMENT, costModel = {}, modules = [], beforeAfter = [],
}) {
  return {
    axis: qualityAxis(axis),
    metrics,
    cost_model: { ...NO_COST_MODEL, ...costModel },
    modules,
    before_after: beforeAfter,
    git_check: gitCheck,
  };
}

// One QUALITY.value.modules row, as quality_series.py::ModuleRow.to_wire
// serves it (that method owns the shape); a null `module` is the no-src
// bucket.
export function qualityModuleRow({
  module, landings = 10, tasks = 10, allocatedLines = 1200, allocatedUsd = 24, usdPer100Lines = 2, ranked = true,
}) {
  return {
    module, landings, tasks, allocated_lines: allocatedLines, allocated_usd: allocatedUsd,
    usd_per_100_lines: usdPer100Lines, ranked,
  };
}

// One QUALITY.value.before_after entry, as quality_series.py::BeforeAfter.to_wire
// serves it (that method owns the shape): measured unless `state` is 'not_yet',
// whose effect and band are then unmeasured.
export function qualityComparison({
  markerId, metric, nBefore = 300, nAfter = 120, effect = 0.05, lo = 0.01, hi = 0.09,
  state = 'measured', etaDays = null, minDetectable = null,
}) {
  const measured = state !== 'not_yet';
  return {
    marker_id: markerId, metric, n_before: nBefore, n_after: nAfter,
    effect: measured ? effect : null, lo: measured ? lo : null, hi: measured ? hi : null,
    state, eta_days: etaDays, min_detectable: minDetectable,
  };
}

const NO_SNAPSHOT_YET = 'no snapshot yet: neither plans/quality-metrics/ nor data/quality-metrics/dark_factory/ '
  + `holds a snapshot file (scanned at ${WIRE_AS_OF})`;

// The whole /api/v2/dashboard/quality body, as api/quality.py::api_quality
// serves it: `quality` (a qualityPayload value) and `markers` (a
// qualityMarkers value) as fresh Datums, `snapshots` as given (a Datum, by
// default the unknown a scan that found neither home serves), and the landing
// window echo `window` asked for and served.
export function qualityBody({
  quality, markers = qualityMarkers([]), snapshots = unreadWireDatum(NO_SNAPSHOT_YET), window = '100',
}) {
  const landings = window === 'all' ? null : Number(window);
  return {
    QUALITY: wireDatum(quality),
    QUALITY_MARKERS: wireDatum(markers),
    QUALITY_SNAPSHOTS: snapshots,
    WINDOW: { requested: window, served: window, landings },
    served_at: WIRE_AS_OF,
  };
}

// One QUALITY_MARKERS.value.markers entry, as
// dashboard/src/dashboard/data/quality_markers.py::Marker.to_wire serves it
// (that method owns the shape): a derived reviewer effort change in
// dark_factory placed at landing `ordinal`, applying to every series unless
// `series` names some. A range (an artefact) also names its `untilOrdinal`.
export function qualityMarker({
  id,
  ordinal,
  kind = 'effort',
  label = `marker ${id}`,
  series = null,
  untilOrdinal = null,
  until = null,
  ref = null,
  at = WIRE_AS_OF,
  scope = 'dark_factory',
  source = { type: 'routing', role: 'reviewer_comprehensive' },
  tasks = [],
}) {
  return { id, at, ordinal, until_ordinal: untilOrdinal, kind, scope, series, until, label, source, ref, tasks };
}

// The QUALITY_MARKERS Datum's value, as quality_markers.py::MarkerStream.to_wire
// serves it: `markers` as given, no availability flag, prompt coverage not yet
// written, and nothing skipped or unparsed.
export function qualityMarkers(markers) {
  return {
    markers,
    availability: [],
    prompt_coverage: {
      state: 'not_yet_written', since: null, roles_py_landings: null, counted_since: null,
      reason: 'no routing decision is folded yet',
    },
    curated_parse_failures: 0,
    skipped_records: 0,
  };
}

// The QUALITY_SNAPSHOTS value and its points, as
// dashboard/src/dashboard/data/quality_snapshots.py::SnapshotSeries.to_wire and
// ::ScannedPoint.to_wire serve them; those methods own the shape. The columns
// are the instrument's --summary headers (scripts/quality_metrics_snapshot.py
// ::_SUMMARY_COLUMNS), and each member row holds the instrument's cell texts.

const SNAPSHOT_COLUMNS = Object.freeze([
  'src files', 'src lines', 'src prose lines', 'src cognitive max / total', 'tests files', 'tests lines',
  'tests cognitive total', 'files >= 1500 lines', 'files >= 2000 lines', 'function-local imports',
  're-export names', 'reach-back imports', 'private patch targets', 'private reads',
]);

const SNAPSHOT_MEMBERS = Object.freeze({
  columns: SNAPSHOT_COLUMNS,
  rows: Object.freeze([
    Object.freeze({
      member: 'dashboard', pseudo: false,
      cells: Object.freeze(['12', '3400', '210', '41 / 380', '9', '2100', '150', '1', '0', '4', '2', '0', '3', '5']),
    }),
    Object.freeze({
      member: 'scripts', pseudo: true,
      cells: Object.freeze(['30', '9100', '640', '77 / 1210', '22', '6600', '410', '2', '1', '11', '0', '3', '6', '9']),
    }),
  ]),
});

const SCHEMA_3_PARAMS = Object.freeze({
  complexipy_version: '6.2.0',
  h14_soft_ceiling_lines: 1500,
  h14_alarm_lines: 2000,
  python_version: '3.13.9',
  instrument: Object.freeze({ quality_metrics_snapshot: 'a'.repeat(40), source_measures: 'b'.repeat(40) }),
});

// One QUALITY_SNAPSHOTS.value.points entry: a complete schema-3 nightly point
// that is its series' first (diff state 'first'), unless overridden. A
// baseline names its file under plans/quality-metrics/.
export function qualitySnapshotPoint({
  id = 'nightly-1',
  baseline = false,
  asOfSha = '1'.repeat(40),
  file = baseline
    ? `/repo/plans/quality-metrics/review-all-dark_factory-${id}.json`
    : `/repo/data/quality-metrics/dark_factory/${asOfSha}.json`,
  committedAt = WIRE_AS_OF,
  runId = `run-${id}`,
  params = SCHEMA_3_PARAMS,
  unknownParams = [],
  complete = true,
  members = SNAPSHOT_MEMBERS,
  h14 = { atSoftCeiling: 3, atAlarm: 1 },
  cycles = { cycles: 2, hidden: 1, typing: 0 },
  deferredImports = 15,
  cycleClosingImports = 4,
  privatePatchTargets = 9,
  diff = { previous_id: null, state: 'first', reason: null },
} = {}) {
  return {
    id,
    file,
    baseline,
    as_of_sha: asOfSha,
    committed_at: committedAt,
    run_id: runId,
    params,
    unknown_params: unknownParams,
    complete,
    members,
    h14: { soft_ceiling_lines: 1500, alarm_lines: 2000, at_soft_ceiling: h14.atSoftCeiling, at_alarm: h14.atAlarm },
    cycles: { cycles: cycles.cycles, hidden_cycles: cycles.hidden, typing_cycles: cycles.typing },
    deferred_imports: deferredImports,
    cycle_closing_imports: cycleClosingImports,
    private_patch_targets: privatePatchTargets,
    diff,
  };
}

// The QUALITY_SNAPSHOTS Datum's value: `points` as given (in served order),
// nothing unplaced and nothing pending unless given.
export function qualitySnapshots(points, { unplaced = [], pendingFiles = 0, pendingDiffs = 0 } = {}) {
  return { points, unplaced, pending: { files: pendingFiles, diffs: pendingDiffs } };
}
